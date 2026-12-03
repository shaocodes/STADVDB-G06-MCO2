// Read path with location transparency and failover.
const db = require('./db');
const { fragmentOf } = require('./fragment');
const { httpError } = require('./replication');

// Read the whole (global) relation: central node if up, otherwise UNION of the fragments.
async function listRows({ node, accountId, limit = 50, offset = 0, includeDeleted = false }) {
  const where = [], params = [];
  if (!includeDeleted) where.push('is_deleted = 0');
  if (accountId) { where.push('account_id = ?'); params.push(+accountId); }
  const sql = `SELECT * FROM trans ${where.length ? 'WHERE ' + where.join(' AND ') : ''} ORDER BY trans_id LIMIT ? OFFSET ?`;
  params.push(+limit, +offset);

  if (node) return { servedBy: [+node], rows: await db.query(+node, sql, params) };

  // Specific account -> its fragment node or central
  if (accountId) {
    for (const id of [fragmentOf(accountId), 1]) {
      try { return { servedBy: [id], rows: await db.query(id, sql, params) }; } catch (e) { if (e.code !== 'NODE_DOWN') throw e; }
    }
    throw httpError(503, 'No replica of this fragment is reachable');
  }

  try { return { servedBy: [1], rows: await db.query(1, sql, params) }; }
  catch (e) { if (e.code !== 'NODE_DOWN') throw e; }

  // Central down: reconstruct the relation from fragments (Node1 = Node2 ∪ Node3)
  const parts = await Promise.all([2, 3].map(id => db.query(id, sql, params)));
  const rows = parts.flat().sort((a, b) => a.trans_id - b.trans_id).slice(0, +limit);
  return { servedBy: [2, 3], rows };
}

async function getRow(transId, node) {
  const order = node ? [+node] : [1, 2, 3];
  for (const id of order) {
    try {
      const rows = await db.query(id, 'SELECT * FROM trans WHERE trans_id = ?', [transId]);
      if (rows.length) return { servedBy: id, row: rows[0] };
    } catch (e) { if (e.code !== 'NODE_DOWN' || node) throw e; }
  }
  throw httpError(404, 'Row not found on any reachable node');
}

// Every copy of a row, per node (for consistency checks in the UI/tests)
async function rowAcrossNodes(transId) {
  const out = {};
  for (const id of [1, 2, 3]) {
    try {
      const rows = await db.query(id, 'SELECT * FROM trans WHERE trans_id = ?', [transId]);
      out[id] = rows[0] || null;
    } catch (e) { out[id] = { unreachable: true }; }
  }
  return out;
}

async function clusterStatus() {
  const nodes = [];
  for (const id of [1, 2, 3]) {
    const up = await db.isUp(id);
    let count = null, pending = null;
    if (up) {
      try {
        [{ c: count }] = await db.query(id, 'SELECT COUNT(*) c FROM trans WHERE is_deleted = 0');
        [{ c: pending }] = await db.query(id, `SELECT COUNT(*) c FROM replication_log WHERE status='PENDING'`);
      } catch { /* ignore */ }
    }
    nodes.push({ id, up, simulatedDown: db.simulatedDown.has(id), rows: count, pendingLogs: pending });
  }
  const [n1, n2, n3] = nodes;
  const fragmentationOk = n1.up && n2.up && n3.up ? n1.rows === n2.rows + n3.rows : null;
  return { nodes, fragmentationOk };
}

module.exports = { listRows, getRow, rowAcrossNodes, clusterStatus };
