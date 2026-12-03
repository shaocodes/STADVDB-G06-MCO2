// Runs every test case several times and produces a log (used by the UI and scripts/run-tests.js).
const cfg = require('./config');
const { runConcurrency, runFailure, runThroughput } = require('./simulate');

async function runAll({ runs = 3, delayMs = 800, onProgress = () => {} } = {}) {
  const started = new Date().toISOString();
  const concurrency = [], failure = [], throughput = [];
  for (const caseNo of [1, 2, 3]) {
    for (const iso of cfg.ISOLATION_LEVELS) {
      for (let r = 1; r <= runs; r++) {
        onProgress(`Concurrency case ${caseNo} / ${iso} / run ${r}`);
        try {
          const res = await runConcurrency({ caseNo, isolation: iso, delayMs, fragNode: r % 2 ? 2 : 3 });
          concurrency.push({ case: caseNo, isolation: iso, run: r, transId: res.transId, totalMs: res.totalMs, anomalies: res.anomalies.join('; ') || 'none', consistent: res.consistency.consistent, pass: res.pass });
        } catch (e) { concurrency.push({ case: caseNo, isolation: iso, run: r, error: e.message, pass: false }); }
      }
    }
  }
  for (const fragNode of [2, 3]) {
    for (let r = 1; r <= runs; r++) {
      for (const pair of [[1, 2], [3, 4]]) {
        for (const caseNo of pair) {
          onProgress(`Failure case ${caseNo} (fragment Node ${fragNode}) / run ${r}`);
          try {
            const res = await runFailure({ caseNo, fragNode });
            failure.push({ case: caseNo, fragNode, run: r, pass: res.pass,
              detail: caseNo % 2 ? `${res.writes.length} writes committed on Node ${res.originNode}, ${res.pendingLogs.length} logs pending for Node ${res.downNode}`
                : `${res.recovery.applied} replayed in ${res.recoveryMs} ms, pending left ${res.pendingLeft}, re-replay applied ${res.secondReplay.applied}` });
          } catch (e) { failure.push({ case: caseNo, fragNode, run: r, error: e.message, pass: false }); }
        }
      }
    }
  }
  for (const iso of cfg.ISOLATION_LEVELS) {
    for (let r = 1; r <= runs; r++) {
      onProgress(`Throughput / ${iso} / run ${r}`);
      try { throughput.push({ run: r, ...(await runThroughput({ isolation: iso })) }); }
      catch (e) { throughput.push({ run: r, isolation: iso, error: e.message }); }
    }
  }
  return { started, finished: new Date().toISOString(), runs, concurrency, failure, throughput };
}

function toCsv(rows) {
  if (!rows.length) return '';
  const cols = [...new Set(rows.flatMap(Object.keys))];
  const esc = v => `"${String(v ?? '').replace(/"/g, '""')}"`;
  return [cols.join(','), ...rows.map(r => cols.map(c => esc(r[c])).join(','))].join('\n');
}

module.exports = { runAll, toCsv };
