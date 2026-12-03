const path = require('path');
const express = require('express');
const cfg = require('./config');
const db = require('./db');
const { write, recover } = require('./replication');
const { listRows, getRow, rowAcrossNodes, clusterStatus } = require('./reads');
const { runConcurrency, runFailure, runThroughput } = require('./simulate');
const { runAll } = require('./tests');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, '..', 'public')));

const h = fn => async (req, res) => {
  try { res.json(await fn(req, res)); }
  catch (e) { res.status(e.status || (e.code === 'NODE_DOWN' ? 503 : 500)).json({ error: e.message }); }
};

app.get('/api/config', h(async () => ({ selfId: cfg.selfId,
  // never send database URLs/passwords to the browser
  nodes: Object.fromEntries(Object.values(cfg.nodes).map(n => [n.id, { id: n.id, name: n.name, host: n.host }])),
  fragSplit: cfg.fragSplit, defaultIsolation: cfg.defaultIsolation, isolationLevels: cfg.ISOLATION_LEVELS })));
app.get('/api/status', h(() => clusterStatus()));

// Data access (transparent: the caller does not need to know where a row lives)
app.get('/api/rows', h(req => listRows({ node: req.query.node, accountId: req.query.account, limit: req.query.limit || 50, offset: req.query.offset || 0 })));
app.get('/api/rows/:id', h(req => getRow(req.params.id, req.query.node)));
app.get('/api/rows/:id/copies', h(req => rowAcrossNodes(req.params.id)));
app.post('/api/rows', h(req => write({ op: 'INSERT', data: req.body, origin: req.body.origin, isolation: req.body.isolation })));
app.put('/api/rows/:id', h(req => write({ op: 'UPDATE', transId: req.params.id, data: req.body, origin: req.body.origin, isolation: req.body.isolation })));
app.delete('/api/rows/:id', h(req => write({ op: 'DELETE', transId: req.params.id, origin: req.query.origin, isolation: req.query.isolation })));

// Replication log + recovery
app.get('/api/logs', h(async req => {
  const node = +(req.query.node || 1);
  return db.query(node, `SELECT log_id, txn_id, op, trans_id, row_version, source_node, target_node, status, attempts, last_error, created_at, applied_at
                         FROM replication_log ORDER BY log_id DESC LIMIT ?`, [+(req.query.limit || 30)]);
}));
app.post('/api/recover', h(() => recover()));
app.post('/api/nodes/:id/state', h(async req => {
  await db.setDown(+req.params.id, !!req.body.down);
  const result = { node: +req.params.id, down: !!req.body.down };
  if (!req.body.down) result.recovery = await recover();
  return result;
}));

// Simulations
app.post('/api/sim/concurrency', h(req => runConcurrency(req.body)));
app.post('/api/sim/failure', h(req => runFailure(req.body)));
app.post('/api/sim/throughput', h(req => runThroughput(req.body)));
app.post('/api/tests/run-all', h(req => runAll({ runs: +(req.body.runs || 3), delayMs: +(req.body.delayMs || 800) })));

// Keep simulated-failure flags in sync with the other app instances
setInterval(() => db.refreshSimState().catch(() => {}), 1000);
// Background recovery: keeps retrying pending replication
setInterval(() => db.refreshSimState().then(() => recover()).catch(() => {}), cfg.recoveryIntervalMs);

db.ensureSchema().then(() => db.refreshSimState()).finally(() => {
  app.listen(cfg.port, () => console.log(`MCO2 app for Node ${cfg.selfId} listening on http://0.0.0.0:${cfg.port}`));
});
