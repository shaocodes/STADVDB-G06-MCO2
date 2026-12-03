// Connection pools to all 3 PostgreSQL nodes + simulated node failure.
const fs = require('fs');
const path = require('path');
const { Pool, types } = require('pg');
const cfg = require('./config');

// Return numbers as JS numbers and dates as plain 'YYYY-MM-DD' strings
types.setTypeParser(1700, v => (v === null ? null : parseFloat(v))); // NUMERIC
types.setTypeParser(20, v => (v === null ? null : Number(v)));       // BIGINT
types.setTypeParser(1082, v => v);                                   // DATE

const pools = {};
for (const n of Object.values(cfg.nodes)) {
  const local = !n.url || /localhost|127\.0\.0\.1|\/tmp/.test(n.url);
  pools[n.id] = new Pool({
    connectionString: n.url,
    ssl: local || process.env.PGSSL === 'false' ? false : { rejectUnauthorized: false },
    max: +(process.env.POOL_SIZE || 8),
    connectionTimeoutMillis: 5000,
    idleTimeoutMillis: 30000,
  });
  pools[n.id].on('error', () => {}); // a dead node must not crash the app
}

// Simulated failures, shared by all app instances through the sim_state table
const simulatedDown = new Set();

class NodeDownError extends Error {
  constructor(id, cause) {
    super(`Node ${id} is unreachable${cause ? ' (' + cause.message + ')' : ' (simulated failure)'}`);
    this.code = 'NODE_DOWN';
    this.nodeId = id;
  }
}

function assertUp(id) {
  if (simulatedDown.has(id)) throw new NodeDownError(id);
}

// mysql-style "?" placeholders -> postgres "$1, $2, ..."
function toPg(sql) {
  let i = 0;
  return sql.replace(/\?/g, () => '$' + (++i));
}

// Thin wrapper so the rest of the code reads like normal transaction code
function wrap(client) {
  return {
    async query(sql, params = []) {
      const r = await client.query(toPg(sql), params);
      return [r.rows, r];
    },
    beginTransaction() { return client.query('BEGIN'); },
    commit() { return client.query('COMMIT'); },
    rollback() { return client.query('ROLLBACK'); },
    release() { client.release(); },
  };
}

async function getConn(id) {
  assertUp(id);
  try {
    return wrap(await pools[id].connect());
  } catch (e) {
    throw new NodeDownError(id, e);
  }
}

async function query(id, sql, params) {
  const conn = await getConn(id);
  try {
    const [rows] = await conn.query(sql, params);
    return rows;
  } finally {
    conn.release();
  }
}

async function isUp(id) {
  if (simulatedDown.has(id)) return false;
  try { await query(id, 'SELECT 1'); return true; } catch { return false; }
}

// Start a transaction with a given isolation level
async function begin(conn, isolation) {
  if (!cfg.ISOLATION_LEVELS.includes(isolation)) throw new Error('Bad isolation level: ' + isolation);
  await conn.query(`BEGIN ISOLATION LEVEL ${isolation}`);
}

// ---- simulated failure flags (written to every physically reachable node) ----
async function setDown(id, down) {
  if (down) simulatedDown.add(id); else simulatedDown.delete(id);
  const at = new Date(); // app clock, so all nodes store the same timestamp
  await Promise.all(Object.keys(pools).map(n => pools[n].query(
    `INSERT INTO sim_state (node_id, down, updated_at) VALUES ($1, $2, $3)
     ON CONFLICT (node_id) DO UPDATE SET down = EXCLUDED.down, updated_at = EXCLUDED.updated_at`, [id, !!down, at]).catch(() => {})));
}

async function refreshSimState() {
  // newest flag per node across all reachable nodes wins
  const latest = {};
  await Promise.all(Object.keys(pools).map(async n => {
    try {
      const r = await pools[n].query('SELECT node_id, down, updated_at FROM sim_state');
      for (const row of r.rows) {
        const t = new Date(row.updated_at).getTime();
        if (!latest[row.node_id] || latest[row.node_id].t < t) latest[row.node_id] = { t, down: row.down };
      }
    } catch { /* node really unreachable */ }
  }));
  for (const [id, v] of Object.entries(latest)) {
    if (v.down) simulatedDown.add(+id); else simulatedDown.delete(+id);
  }
}

async function ensureSchema() {
  const sql = fs.readFileSync(path.join(__dirname, '..', 'sql', 'schema.sql'), 'utf8');
  for (const id of Object.keys(pools)) {
    try { await pools[id].query(sql); } catch (e) { console.warn(`Schema on node ${id}: ${e.message}`); }
  }
}

async function closeAll() {
  await Promise.all(Object.values(pools).map(p => p.end().catch(() => {})));
}

module.exports = { pools, getConn, query, isUp, setDown, refreshSimState, simulatedDown, assertUp, begin, NodeDownError, ensureSchema, closeAll };
