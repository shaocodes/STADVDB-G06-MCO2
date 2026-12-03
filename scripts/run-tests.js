// Usage: npm run test-cases -- [runs]
const fs = require('fs');
const path = require('path');
const { runAll, toCsv } = require('../src/tests');
const db = require('../src/db');

(async () => {
  const runs = +(process.argv[2] || 3);
  const out = await runAll({ runs, onProgress: m => console.log(m) });
  const dir = path.join(__dirname, '..', 'results');
  fs.mkdirSync(dir, { recursive: true });
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  fs.writeFileSync(path.join(dir, `results-${stamp}.json`), JSON.stringify(out, null, 2));
  for (const k of ['concurrency', 'failure', 'throughput']) fs.writeFileSync(path.join(dir, `${k}-${stamp}.csv`), toCsv(out[k]));
  const fails = [...out.concurrency, ...out.failure].filter(r => !r.pass).length;
  console.log(`\nDone. ${out.concurrency.length + out.failure.length} case runs, ${fails} failed. Results in results/`);
  console.table(out.throughput);
  await db.closeAll();
  process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
