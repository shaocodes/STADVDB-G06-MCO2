// Concurrency, failure and recovery simulations (Steps 3 and 4 of the spec).
const cfg = require('./config');
const db = require('./db');
const { fragmentOf } = require('./fragment');
const { write, recover, sleep, httpError } = require('./replication');
const { rowAcrossNodes } = require('./reads');

function timeline() {
  const t0 = Date.now();
  const events = [];
  const log = (txn, node, event, detail = {}) => events.push({ t: Date.now() - t0, txn, node, event, ...detail });
  return { events, log, now: () => Date.now() - t0 };
}

async function pickRow(transId, fragNode) {
  if (transId) {
    const copies = await rowAcrossNodes(transId);
    const row = Object.values(copies).find(r => r && !r.unreachable && !r.is_deleted);
    if (!row) throw httpError(404, `trans_id ${transId} not found`);
    return row;
  }
  const want = fragNode || 2;
  const rows = await db.query(want, 'SELECT * FROM trans WHERE is_deleted = 0 ORDER BY random() LIMIT 1');
  if (!rows.length) throw httpError(400, `Node ${want} has no rows - load data first`);
  return rows[0];
}

// Compare the replicas of a row; consistent if every reachable replica has the same version & values.
async function checkConsistency(transId, expected = {}) {
  const copies = await rowAcrossNodes(transId);
  const live = Object.entries(copies).filter(([, r]) => r && !r.unreachable);
  const holders = live.filter(([, r]) => r);
  const sig = r => `${r.version}|${r.amount}|${r.trans_type}|${r.trans_date}|${r.is_deleted}`;
  const same = new Set(holders.map(([, r]) => sig(r))).size <= 1;
  const sample = holders[0] ? holders[0][1] : null;
  let expectedOk = true;
  if (sample && expected.amount !== undefined) expectedOk = Number(sample.amount) === Number(expected.amount);
  if (sample && expected.is_deleted !== undefined) expectedOk = expectedOk && sample.is_deleted === expected.is_deleted;
  // A row must exist on exactly 2 nodes (central + its fragment)
  const placementOk = holders.length === 2 || live.length < 3;
  return {
    consistent: same && expectedOk && placementOk,
    replicasIdentical: same, expectedOk, placementOk,
    copies: Object.fromEntries(Object.entries(copies).map(([k, r]) => [k, r && !r.unreachable ? { amount: r.amount, version: r.version, is_deleted: r.is_deleted } : r])),
  };
}

// A read-only transaction: read, wait, read again (to expose dirty / non-repeatable reads).
async function readerTxn(name, node, transId, isolation, waitMs, tl) {
  const conn = await db.getConn(node);
  try {
    await db.begin(conn, isolation);
    tl.log(name, node, 'begin', { isolation });
    const [[r1]] = await conn.query('SELECT amount, version FROM trans WHERE trans_id = ?', [transId]);
    const t1 = tl.now();
    tl.log(name, node, 'read', { value: r1 && r1.amount, version: r1 && r1.version });
    await sleep(waitMs);
    const [[r2]] = await conn.query('SELECT amount, version FROM trans WHERE trans_id = ?', [transId]);
    const t2 = tl.now();
    tl.log(name, node, 'read', { value: r2 && r2.amount, version: r2 && r2.version });
    await conn.commit();
    tl.log(name, node, 'commit');
    return { name, node, reads: [{ t: t1, value: r1 && r1.amount }, { t: t2, value: r2 && r2.amount }] };
  } catch (e) {
    await conn.rollback().catch(() => {});
    tl.log(name, node, 'abort', { error: e.message });
    return { name, node, error: e.message };
  } finally {
    conn.release();
  }
}

async function writerTxn(name, node, transId, isolation, opts, tl) {
  try {
    const res = await write({
      op: opts.op || 'UPDATE', transId, amountDelta: opts.delta, origin: node, strictOrigin: true,
      isolation, holdMs: opts.holdMs || 0,
      onEvent: (event, d) => tl.log(name, d.node || node, event, d),
    });
    return { name, node, ok: true, committedAt: tl.events.filter(e => e.txn === name && e.event === 'commit').map(e => e.t)[0], result: res };
  } catch (e) {
    tl.log(name, node, 'abort', { error: e.message });
    return { name, node, ok: false, error: e.message };
  }
}

/**
 * Concurrency cases
 *  1: concurrent reads of the same item on 2+ nodes
 *  2: one writer (update/delete) + concurrent readers of the same item
 *  3: concurrent writers of the same item on 2+ nodes
 */
async function runConcurrency({ caseNo, isolation = cfg.defaultIsolation, transId, fragNode, delayMs = 1500, writeOp = 'UPDATE' }) {
  caseNo = +caseNo;
  const row = await pickRow(transId, fragNode);
  const id = row.trans_id;
  const F = fragmentOf(row.account_id);
  const initial = { amount: row.amount, version: row.version };
  const tl = timeline();
  let txns = [], expected = {};

  if (caseNo === 1) {
    txns = await Promise.all([
      readerTxn('T1', 1, id, isolation, delayMs, tl),
      readerTxn('T2', F, id, isolation, delayMs, tl),
      readerTxn('T3', 1, id, isolation, delayMs / 2, tl),
    ]);
    expected.amount = initial.amount;
  } else if (caseNo === 2) {
    const delta = 100;
    txns = await Promise.all([
      writerTxn('W1', F, id, isolation, { delta, holdMs: delayMs, op: writeOp }, tl),
      (async () => { await sleep(delayMs / 3); return readerTxn('R1', F, id, isolation, delayMs, tl); })(),
      (async () => { await sleep(delayMs / 3); return readerTxn('R2', 1, id, isolation, delayMs, tl); })(),
    ]);
    if (writeOp === 'DELETE') expected.is_deleted = 1;
    else expected.amount = Math.round((initial.amount + delta) * 100) / 100;
  } else if (caseNo === 3) {
    const deltas = { W1: 100, W2: 50 };
    txns = await Promise.all([
      writerTxn('W1', 1, id, isolation, { delta: deltas.W1, holdMs: delayMs, op: 'UPDATE' }, tl),
      (async () => { await sleep(50); return writerTxn('W2', F, id, isolation, { delta: deltas.W2, holdMs: delayMs / 2, op: writeOp }, tl); })(),
    ]);
    if (writeOp === 'DELETE') expected.is_deleted = 1;
    else expected.amount = Math.round((initial.amount + deltas.W1 + deltas.W2) * 100) / 100;
  } else throw httpError(400, 'caseNo must be 1, 2 or 3');

  // Anomaly detection (for the isolation-level comparison).
  // A read counts as dirty only if it returned clearly (>20 ms) before the writer committed;
  // a reader that was blocked by the writer's lock returns at the same moment as the commit.
  const anomalies = [];
  const writer = txns.find(t => t.name && t.name.startsWith('W') && t.ok);
  const commitT = writer ? writer.committedAt : null;
  for (const t of txns) {
    if (!t.reads) continue;
    const [a, b] = t.reads;
    if (a.value !== b.value) anomalies.push(`${t.name}@Node${t.node}: non-repeatable read (${a.value} -> ${b.value})`);
    if (caseNo === 2 && commitT != null) {
      for (const r of t.reads) {
        if (r.t + 20 < commitT && Number(r.value) !== Number(initial.amount)) anomalies.push(`${t.name}@Node${t.node}: dirty read of ${r.value} at ${r.t}ms (writer committed at ${commitT}ms)`);
      }
    }
  }

  await recover(); // drain anything left pending (should be nothing when all nodes are up)
  const consistency = await checkConsistency(id, expected);
  const totalMs = tl.now();
  return {
    case: caseNo, isolation, transId: id, accountId: row.account_id, replicas: [1, F],
    initial, expected, totalMs, anomalies, transactions: txns.map(t => ({ ...t, result: t.result ? { replicated: t.result.replicated, version: t.result.row.version, amount: t.result.row.amount, retries: t.result.retries } : undefined })),
    retries: txns.reduce((a, t) => a + ((t.result && t.result.retries) || 0), 0),
    timeline: tl.events, consistency, pass: consistency.consistent && txns.every(t => !t.error),
  };
}

/**
 * Failure / recovery cases
 *  1: replication from Node 2/3 -> central fails (central down)
 *  2: central comes back and replays the missed writes
 *  3: replication from central -> Node 2/3 fails (fragment node down)
 *  4: fragment node comes back and replays the missed writes
 */
const failureState = { 1: null, 3: null }; // remembers writes made during the outage

async function runFailure({ caseNo, fragNode = 2, writes = 3 }) {
  caseNo = +caseNo; fragNode = +fragNode;
  const tl = timeline();
  const downNode = caseNo <= 2 ? 1 : fragNode;
  const originNode = caseNo <= 2 ? fragNode : 1;
  const key = caseNo <= 2 ? 1 : 3;

  if (caseNo === 1 || caseNo === 3) {
    await db.setDown(downNode, true);
    tl.log('SYS', downNode, 'node_failed');
    const results = [];
    const touched = [];
    for (let i = 0; i < writes; i++) {
      const row = (await db.query(originNode, `SELECT * FROM trans WHERE is_deleted=0 AND account_id ${fragNode === 2 ? '<=' : '>'} ? ORDER BY random() LIMIT 1`, [cfg.fragSplit]))[0];
      if (!row) throw httpError(400, 'No rows to update - load data first');
      const r = await write({ op: 'UPDATE', transId: row.trans_id, amountDelta: 10 * (i + 1), origin: originNode, strictOrigin: true, onEvent: (e, d) => tl.log(`U${i + 1}`, d.node || originNode, e, d) });
      results.push(r); touched.push(row.trans_id);
    }
    // plus one INSERT while the node is down
    const acct = fragNode === 2 ? 1 : cfg.fragSplit + 1;
    const ins = await write({ op: 'INSERT', data: { account_id: acct, trans_date: new Date().toISOString().slice(0, 10), trans_type: 'TEST', amount: 123.45 }, origin: originNode, strictOrigin: true, onEvent: (e, d) => tl.log('I1', d.node || originNode, e, d) });
    results.push(ins); touched.push(ins.row.trans_id);

    // Users are shielded: data is still readable through the surviving replica
    const readable = [];
    for (const id of touched) {
      try { const r = await db.query(originNode, 'SELECT amount, version FROM trans WHERE trans_id=?', [id]); readable.push({ transId: id, servedBy: originNode, ...r[0] }); }
      catch (e) { readable.push({ transId: id, error: e.message }); }
    }
    const pending = await db.query(originNode, `SELECT log_id, op, trans_id, row_version, target_node, status, attempts, last_error FROM replication_log WHERE status='PENDING' AND target_node=? ORDER BY log_id`, [downNode]);
    failureState[key] = { touched };
    const pass = results.every(r => r.pending) && pending.length >= touched.length && readable.every(r => !r.error);
    return {
      case: caseNo, downNode, originNode, writes: results.map(r => ({ op: r.op, transId: r.row.trans_id, version: r.row.version, amount: r.row.amount, committedOnOrigin: true, replicated: r.replicated, logId: r.logId })),
      pendingLogs: pending, stillReadable: readable, timeline: tl.events, pass,
      note: `Node ${downNode} is still DOWN. Run case ${caseNo + 1} to bring it back and recover.`,
    };
  }

  if (caseNo === 2 || caseNo === 4) {
    await db.refreshSimState();
    let touched = failureState[key] && failureState[key].touched;
    if (db.simulatedDown.has(downNode) && !touched) {
      // node was failed from another app instance: the missed writes are in the pending log
      const pend = await db.query(originNode, `SELECT DISTINCT trans_id FROM replication_log WHERE status='PENDING' AND target_node=?`, [downNode]);
      touched = pend.map(p => p.trans_id);
    }
    if (!db.simulatedDown.has(downNode) || !touched || !touched.length) {
      // run the failure part first so there are missed writes to recover
      await runFailure({ caseNo: caseNo - 1, fragNode, writes });
      touched = failureState[key].touched;
    }
    const before = await Promise.all(touched.map(id => rowAcrossNodes(id)));
    await db.setDown(downNode, false);
    tl.log('SYS', downNode, 'node_recovered');
    const t = Date.now();
    const rec = await recover({ onEvent: (e, d) => tl.log('RECOVERY', d.to, e, d) });
    const recoveryMs = Date.now() - t;
    const checks = await Promise.all(touched.map(id => checkConsistency(id)));
    const pendingLeft = (await db.query(originNode, `SELECT COUNT(*) c FROM replication_log WHERE status='PENDING' AND target_node=?`, [downNode]))[0].c;
    // idempotency check: replaying again must change nothing
    const second = await recover();
    failureState[key] = null;
    return {
      case: caseNo, recoveredNode: downNode, recovery: rec, recoveryMs,
      beforeRecovery: before.map((c, i) => ({ transId: touched[i], copies: c })),
      afterRecovery: checks.map((c, i) => ({ transId: touched[i], ...c })),
      pendingLeft, secondReplay: { applied: second.applied }, timeline: tl.events,
      pass: checks.every(c => c.consistent) && pendingLeft === 0 && second.applied === 0,
    };
  }
  throw httpError(400, 'caseNo must be 1-4');
}

/**
 * Throughput benchmark per isolation level: N concurrent transactions (mix of reads and
 * read-modify-writes on a small hot set) spread over the nodes, then check consistency.
 */
async function runThroughput({ isolation = cfg.defaultIsolation, n = 40, hotRows = 5, writeRatio = 0.3 }) {
  n = +n; hotRows = +hotRows;
  const rows = await db.query(1, 'SELECT * FROM trans WHERE is_deleted = 0 ORDER BY trans_id LIMIT ?', [hotRows]);
  if (!rows.length) throw httpError(400, 'Load data first');
  const expected = Object.fromEntries(rows.map(r => [r.trans_id, Number(r.amount)]));
  let errors = 0, reads = 0, writesOk = 0, retries = 0;
  const t0 = Date.now();
  await Promise.all(Array.from({ length: n }, async (_, i) => {
    const r = rows[i % rows.length];
    const F = fragmentOf(r.account_id);
    const node = i % 2 ? 1 : F;
    if (Math.random() < writeRatio) {
      try { const w = await write({ op: 'UPDATE', transId: r.trans_id, amountDelta: 1, origin: node, strictOrigin: true, isolation }); writesOk++; retries += w.retries; expected[r.trans_id] += 1; }
      catch { errors++; }
    } else {
      const conn = await db.getConn(node);
      try { await db.begin(conn, isolation); await conn.query('SELECT * FROM trans WHERE trans_id=?', [r.trans_id]); await conn.commit(); reads++; }
      catch { errors++; await conn.rollback().catch(() => {}); }
      finally { conn.release(); }
    }
  }));
  const ms = Date.now() - t0;
  await recover();
  const checks = await Promise.all(rows.map(r => checkConsistency(r.trans_id, { amount: Math.round(expected[r.trans_id] * 100) / 100 })));
  return { isolation, transactions: n, reads, writes: writesOk, retries, errors, ms, tps: Math.round(n / (ms / 1000) * 10) / 10, consistent: checks.every(c => c.consistent) };
}

module.exports = { runConcurrency, runFailure, runThroughput, checkConsistency };
