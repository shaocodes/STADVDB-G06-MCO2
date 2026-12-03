// Horizontal fragmentation + replica lookup.
const cfg = require('./config');
const db = require('./db');

// Fragmentation predicate (on account_id, which is never updated, so rows never migrate).
function fragmentOf(accountId) {
  return Number(accountId) <= cfg.fragSplit ? 2 : 3;
}

// Each row lives on exactly two nodes: the central node and its fragment node.
function replicasOf(accountId) {
  return [1, fragmentOf(accountId)];
}

// Find a row by primary key without the caller knowing where it is (location transparency).
async function locateRow(transId) {
  for (const id of [1, 2, 3]) {
    try {
      const rows = await db.query(id, 'SELECT * FROM trans WHERE trans_id = ?', [transId]);
      if (rows.length) return rows[0];
    } catch (e) {
      if (e.code !== 'NODE_DOWN') throw e;
    }
  }
  return null;
}

module.exports = { fragmentOf, replicasOf, locateRow };
