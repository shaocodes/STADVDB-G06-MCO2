require('dotenv').config();

const env = process.env;
const nodes = {
  1: { id: 1, name: 'Node 1 (Central)', url: env.NODE1_URL },
  2: { id: 2, name: 'Node 2 (Fragment A)', url: env.NODE2_URL },
  3: { id: 3, name: 'Node 3 (Fragment B)', url: env.NODE3_URL },
};
// Display-safe host for the UI (never show passwords)
for (const n of Object.values(nodes)) {
  try { n.host = new URL(n.url).host; } catch { n.host = '(not configured)'; }
}

const ISOLATION_LEVELS = ['READ UNCOMMITTED', 'READ COMMITTED', 'REPEATABLE READ', 'SERIALIZABLE'];

module.exports = {
  selfId: +(env.SELF_NODE || 1),
  port: +(env.PORT || 3000),
  nodes,
  fragSplit: +(env.FRAG_SPLIT || 2500),
  defaultIsolation: ISOLATION_LEVELS.includes(env.ISOLATION) ? env.ISOLATION : 'READ COMMITTED',
  recoveryIntervalMs: +(env.RECOVERY_INTERVAL_MS || 5000),
  ISOLATION_LEVELS,
};
