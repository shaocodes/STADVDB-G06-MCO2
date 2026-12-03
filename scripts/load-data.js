// Loads the source table (local MySQL financedata.trans) into the 3 PostgreSQL nodes:
// every row -> Node 1 (central); account_id <= FRAG_SPLIT -> Node 2, else -> Node 3.
// Usage: npm run load            (all rows)
//        npm run load -- 100000  (first 100k rows, faster for testing)
require('dotenv').config();
const mysql = require('mysql2/promise');
const cfg = require('../src/config');
const db = require('../src/db');
const { fragmentOf } = require('../src/fragment');

const BATCH = 5000;
const COLS = ['trans_id', 'account_id', 'trans_date', 'trans_type', 'amount', 'version', 'is_deleted'];

async function insertBatch(nodeId, rows) {
  const params = [];
  const values = rows.map((r, i) => {
    params.push(r.trans_id, r.account_id, r.trans_date, r.trans_type || 'UNKNOWN', r.amount, 1, 0);
    const b = i * COLS.length;
    return '(' + COLS.map((_, j) => '$' + (b + j + 1)).join(',') + ')';
  });
  await db.pools[nodeId].query(`INSERT INTO trans (${COLS.join(',')}) VALUES ${values.join(',')}`, params);
}

(async () => {
  const limit = process.argv[2] ? +process.argv[2] : null;
  await db.ensureSchema();

  const src = await mysql.createConnection({
    host: process.env.SOURCE_HOST || '127.0.0.1', port: +(process.env.SOURCE_PORT || 3306),
    user: process.env.SOURCE_USER, password: process.env.SOURCE_PASSWORD,
    database: process.env.SOURCE_DB || 'financedata', dateStrings: true, decimalNumbers: true,
  });
  let sql = process.env.SOURCE_QUERY || 'SELECT trans_id, account_id, newdate AS trans_date, type AS trans_type, amount FROM trans';
  sql += ' ORDER BY trans_id' + (limit ? ` LIMIT ${limit}` : '');
  console.log('Reading source:', sql);
  const [rows] = await src.query(sql);
  await src.end();
  console.log(`Read ${rows.length} rows from MySQL`);

  for (const id of [1, 2, 3]) {
    await db.pools[id].query('TRUNCATE trans, replication_log, sim_state');
  }
  const targets = { 1: rows, 2: [], 3: [] };
  for (const r of rows) targets[fragmentOf(r.account_id)].push(r);

  // load the three nodes in parallel
  const progress = { 1: 0, 2: 0, 3: 0 };
  let last = 0;
  const show = () => { if (Date.now() - last < 2000) return; last = Date.now(); console.log(`\rNode1 ${progress[1]}/${targets[1].length}  Node2 ${progress[2]}/${targets[2].length}  Node3 ${progress[3]}/${targets[3].length}`); };
  await Promise.all([1, 2, 3].map(async id => {
    const list = targets[id];
    for (let i = 0; i < list.length; i += BATCH) {
      await insertBatch(id, list.slice(i, i + BATCH));
      progress[id] = Math.min(i + BATCH, list.length); show();
    }
  }));
  for (const id of [1, 2, 3]) await db.pools[id].query('ANALYZE trans');
  console.log(`\nDone. Node1=${targets[1].length}, Node2=${targets[2].length}, Node3=${targets[3].length} (Node2+Node3=${targets[2].length + targets[3].length})`);
  await db.closeAll();
})().catch(e => { console.error(e); process.exit(1); });
