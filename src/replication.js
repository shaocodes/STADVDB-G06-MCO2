// Global update strategy, replication, and recovery.
//
// WRITE ALGORITHM (multi-master: a row can be written at the central node OR at its fragment node)
//  0. (PostgreSQL) If the DB aborts the transaction with a serialization failure, retry the whole write.
//  1. Find the row's two replicas: central (1) and fragment node F.
//  2. Choose the origin node (requested node, else this app's node, else any live replica).
//  3. Open a transaction on every live replica and lock the row with SELECT ... FOR UPDATE,
//     ALWAYS in the same global order (Node 1 first, then F) -> no distributed deadlock,
//     and concurrent writers on different nodes are serialized.
//  4. Build the new row from the newest locked copy, version = version + 1.
//  5. On the origin: write the row AND insert a PENDING entry in replication_log
//     (same local transaction, so the log can never miss a committed write). Commit.
//  6. On the other replica: apply the row only if its version is newer (idempotent). Commit,
//     then mark the log entry APPLIED.
//  7. If the other replica is down or the write fails there, roll it back and leave the log
//     PENDING. The recovery process replays it once the node is back.
//
// RECOVERY ALGORITHM
//  Periodically (and on demand), for each live node, read its PENDING log entries in log_id order;
//  for each entry whose target node is reachable, apply the after-image with the same version check,
//  then mark it APPLIED. Re-running is safe because older/equal versions are skipped.

const crypto = require('crypto');
const cfg = require('./config');
const db = require('./db');
const { replicasOf, locateRow } = require('./fragment');

const COLS = ['trans_id', 'account_id', 'trans_date', 'trans_type', 'amount', 'version', 'is_deleted'];
const UPSERT_SQL = `INSERT INTO trans (${COLS.join(',')}, updated_at) VALUES (${COLS.map(() => '?').join(',')}, NOW())
  ON CONFLICT (trans_id) DO UPDATE SET ${COLS.filter(c => c !== 'trans_id').map(c => `${c} = EXCLUDED.${c}`).join(', ')}, updated_at = NOW()`;

const sleep = ms => new Promise(r => setTimeout(r, ms));
const pick = row => Object.fromEntries(COLS.map(c => [c, row[c]]));

async function upsertRow(conn, row) {
  await conn.query(UPSERT_SQL, COLS.map(c => row[c]));
}

// Apply an incoming row image only if it is newer than what the replica has (idempotent).
async function applyIfNewer(conn, row) {
  const [cur] = await conn.query('SELECT version FROM trans WHERE trans_id = ? FOR UPDATE', [row.trans_id]);
  if (cur.length && cur[0].version >= row.version) return 'SKIPPED_OLDER';
  await upsertRow(conn, row);
  return 'APPLIED';
}

async function safeRollback(conn) { try { await conn.rollback(); } catch { /* ignore */ } }

/**
 * Perform a global write.
 * @param {object} o
 *   op: 'INSERT' | 'UPDATE' | 'DELETE'
 *   transId: for UPDATE/DELETE
 *   data: { account_id, trans_date, trans_type, amount } (INSERT) or fields to change (UPDATE)
 *   amountDelta: optional, add to amount (used by concurrency tests to detect lost updates)
 *   origin: node where the transaction is submitted (optional)
 *   isolation: isolation level
 *   holdMs: keep the origin transaction open this long before committing (simulations)
 *   onEvent: callback(eventName, detail) for the simulation timeline
 */
// PostgreSQL aborts a transaction under REPEATABLE READ / SERIALIZABLE when it would
// conflict with a concurrent one (SQLSTATE 40001), or picks a deadlock victim (40P01).
// The global write is then simply retried from the start.
const RETRYABLE = new Set(['40001', '40P01']);

// A global write holds one connection on each replica while it waits for row locks.
// If every pooled connection were taken by waiting writers, they would wait on each
// other forever (pool deadlock). Capping concurrent global writes below the pool size
// guarantees a free connection always exists.
const MAX_CONCURRENT_WRITES = Math.max(1, +(process.env.POOL_SIZE || 8) - 2);
let activeWrites = 0;
const waiting = [];
async function acquireWriteSlot() {
  if (activeWrites < MAX_CONCURRENT_WRITES) { activeWrites++; return; }
  await new Promise(r => waiting.push(r));
}
function releaseWriteSlot() {
  const next = waiting.shift();
  if (next) next(); else activeWrites--;
}

async function write(o) {
  await acquireWriteSlot();
  try { return await writeWithRetry(o); } finally { releaseWriteSlot(); }
}

async function writeWithRetry(o) {
  const maxRetries = o.maxRetries ?? 5;
  for (let attempt = 0; ; attempt++) {
    try {
      const res = await writeOnce(o);
      res.retries = attempt;
      return res;
    } catch (e) {
      if (!RETRYABLE.has(e.code) || attempt >= maxRetries) throw e;
      (o.onEvent || (() => {}))('retry', { attempt: attempt + 1, reason: e.code === '40001' ? 'serialization failure' : 'deadlock' });
      await sleep(20 + Math.random() * 80);
    }
  }
}

async function writeOnce(o) {
  const op = o.op;
  const isolation = o.isolation || cfg.defaultIsolation;
  const ev = o.onEvent || (() => {});
  const txnId = o.txnId || crypto.randomUUID();

  // 1. Locate the row's replicas
  let accountId;
  if (op === 'INSERT') {
    accountId = o.data.account_id;
  } else {
    const found = await locateRow(o.transId);
    if (!found) throw httpError(404, `trans_id ${o.transId} not found on any reachable node`);
    accountId = found.account_id;
  }
  const replicas = replicasOf(accountId); // [1, F] - already in global lock order

  // 2. Choose origin
  let origin = o.origin ? Number(o.origin) : (replicas.includes(cfg.selfId) ? cfg.selfId : replicas[1]);
  if (!replicas.includes(origin)) {
    throw httpError(400, `Node ${origin} does not store account ${accountId}; replicas are ${replicas.join(' & ')}`);
  }
  if (!(await db.isUp(origin))) {
    const alt = replicas.find(r => r !== origin);
    if (o.strictOrigin || !(await db.isUp(alt))) throw httpError(503, `No live replica can accept the write (node ${origin} down)`);
    ev('failover', { from: origin, to: alt });
    origin = alt;
  }
  const other = replicas.find(r => r !== origin);

  // 3. Open transactions + lock in global order
  const conns = {};
  try {
    for (const id of replicas) {
      try {
        conns[id] = await db.getConn(id);
        await db.begin(conns[id], isolation);
      } catch (e) {
        if (conns[id]) conns[id].release();
        delete conns[id];
        if (id === origin) throw e;
        ev('replica_unreachable', { node: id, error: e.message });
      }
    }
    if (!conns[origin]) throw httpError(503, `Origin node ${origin} unreachable`);

    const locked = {};
    for (const id of replicas) {
      if (!conns[id]) continue;
      ev('lock_wait', { node: id });
      try {
        if (op !== 'INSERT') {
          const [rows] = await conns[id].query('SELECT * FROM trans WHERE trans_id = ? FOR UPDATE', [o.transId]);
          locked[id] = rows[0] || null;
        }
        ev('lock_acquired', { node: id, value: locked[id] ? locked[id].amount : null });
      } catch (e) {
        if (id === origin || RETRYABLE.has(e.code)) throw e;
        await safeRollback(conns[id]); conns[id].release(); delete conns[id];
        ev('replica_unreachable', { node: id, error: e.message });
      }
    }

    // 4. Build new row image from the newest copy
    let newRow;
    if (op === 'INSERT') {
      newRow = {
        trans_id: o.data.trans_id || Date.now() * 10 + origin, // globally unique without coordination
        account_id: Number(o.data.account_id),
        trans_date: o.data.trans_date,
        trans_type: o.data.trans_type,
        amount: Number(o.data.amount),
        version: 1, is_deleted: 0,
      };
    } else {
      const base = Object.values(locked).filter(Boolean).sort((a, b) => b.version - a.version)[0];
      if (!base || base.is_deleted) throw httpError(404, `trans_id ${o.transId} not found`);
      newRow = pick(base);
      newRow.version = base.version + 1;
      if (op === 'DELETE') newRow.is_deleted = 1;
      else {
        const d = o.data || {};
        for (const c of ['trans_date', 'trans_type', 'amount']) if (d[c] !== undefined && d[c] !== '') newRow[c] = c === 'amount' ? Number(d[c]) : d[c];
        if (o.amountDelta) newRow.amount = Math.round((Number(newRow.amount) + Number(o.amountDelta)) * 100) / 100;
      }
    }

    // 5. Write + log on origin, then commit
    await upsertRow(conns[origin], newRow);
    const [[logRow]] = await conns[origin].query(
      `INSERT INTO replication_log (txn_id, op, trans_id, row_version, payload, source_node, target_node)
       VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING log_id`,
      [txnId, op, newRow.trans_id, newRow.version, JSON.stringify(newRow), origin, other]);
    ev('write_local', { node: origin, value: newRow.amount, version: newRow.version });
    if (o.holdMs) { ev('holding', { node: origin, ms: o.holdMs }); await sleep(o.holdMs); }
    await conns[origin].commit();
    ev('commit', { node: origin });

    // 6/7. Replicate to the other replica
    let replicated = false, replicationError = null;
    if (conns[other]) {
      try {
        db.assertUp(other); // node may have "failed" while we were working
        const res = await applyIfNewer(conns[other], newRow);
        await conns[other].commit();
        await db.query(origin, `UPDATE replication_log SET status='APPLIED', attempts=attempts+1, applied_at=NOW() WHERE log_id=?`, [logRow.log_id]);
        replicated = true;
        ev('replicated', { node: other, result: res });
      } catch (e) {
        await safeRollback(conns[other]);
        replicationError = e.message;
      }
    } else {
      replicationError = `Node ${other} unreachable`;
    }
    if (!replicated) {
      await db.query(origin, `UPDATE replication_log SET attempts=attempts+1, last_error=? WHERE log_id=?`,
        [String(replicationError).slice(0, 250), logRow.log_id]).catch(() => {});
      ev('replication_pending', { node: other, error: replicationError });
    }

    return { txnId, op, origin, target: other, replicated, pending: !replicated, logId: logRow.log_id, row: newRow, error: replicationError };
  } catch (e) {
    for (const c of Object.values(conns)) await safeRollback(c);
    ev('abort', { error: e.message });
    throw e;
  } finally {
    for (const c of Object.values(conns)) c.release();
  }
}

// ---------------- Recovery ----------------
let recovering = false;
async function recover({ onEvent } = {}) {
  if (recovering) return { skipped: true, reason: 'recovery already running' };
  recovering = true;
  const ev = onEvent || (() => {});
  const summary = { applied: 0, skippedOlder: 0, stillPending: 0, entries: [] };
  try {
    for (const src of [1, 2, 3]) {
      if (!(await db.isUp(src))) continue;
      const logs = await db.query(src, `SELECT * FROM replication_log WHERE status='PENDING' ORDER BY log_id`);
      for (const log of logs) {
        const tgt = log.target_node;
        if (!(await db.isUp(tgt))) { summary.stillPending++; continue; }
        const row = typeof log.payload === 'string' ? JSON.parse(log.payload) : log.payload;
        let conn;
        try {
          conn = await db.getConn(tgt);
          await db.begin(conn, 'READ COMMITTED');
          const res = await applyIfNewer(conn, row);
          await conn.commit();
          await db.query(src, `UPDATE replication_log SET status='APPLIED', attempts=attempts+1, applied_at=NOW(), last_error=NULL WHERE log_id=?`, [log.log_id]);
          if (res === 'APPLIED') summary.applied++; else summary.skippedOlder++;
          const entry = { logId: log.log_id, from: src, to: tgt, transId: log.trans_id, version: log.row_version, result: res };
          summary.entries.push(entry);
          ev('replayed', entry);
        } catch (e) {
          if (conn) await safeRollback(conn);
          summary.stillPending++;
          await db.query(src, `UPDATE replication_log SET attempts=attempts+1, last_error=? WHERE log_id=?`, [e.message.slice(0, 250), log.log_id]).catch(() => {});
        } finally {
          if (conn) conn.release();
        }
      }
    }
  } finally {
    recovering = false;
  }
  return summary;
}

function httpError(status, msg) { const e = new Error(msg); e.status = status; return e; }

module.exports = { write, recover, applyIfNewer, upsertRow, sleep, httpError, COLS };
