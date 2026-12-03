# STADVDB MCO2 – 3-Node Distributed Database (PostgreSQL on Render)

Node.js/Express + PostgreSQL. The same app runs on all 3 nodes. Replication, concurrency
control and recovery are **our own code** in `src/replication.js`; no PostgreSQL replication
features are used.

| Node | Contents |
|---|---|
| Node 1 (Central) | all rows of `trans` (1,056,320) |
| Node 2 | rows with `account_id <= 2500` (542,924) |
| Node 3 | rows with `account_id > 2500` (513,396) |

Node 2 ∩ Node 3 = ∅ and Node 2 ∪ Node 3 = Node 1 (the Cluster tab checks this live).

## Files
| File | What it does |
|---|---|
| `sql/schema.sql` | Homogeneous schema (created automatically on startup): `trans`, `replication_log`, `sim_state` |
| `src/fragment.js` | Fragmentation rule, replica lookup |
| `src/replication.js` | **Update/replication algorithm** and **recovery algorithm** (read the header comment) |
| `src/reads.js` | Transparent reads with failover (central down → union of Node 2 + Node 3) |
| `src/simulate.js` | Concurrency cases 1–3, failure cases 1–4, throughput benchmark |
| `src/tests.js`, `scripts/run-tests.js` | Runs every case ×3 under all isolation levels, logs to `results/` |
| `scripts/load-data.js` | Copies `financedata.trans` from your local MySQL into the 3 nodes |
| `public/` | Web UI |

## Deploy on Render (each of the 3 teammates)
1. **New → Postgres**: name `mco2-nodeN`, database `mco2`, region **Singapore**, plan **Free**.
   Copy the **External Database URL** and share it with the group.
2. **New → Web Service** → connect the GitHub repo → region **Singapore**, runtime **Node**,
   build `npm install`, start `npm start`, plan **Free**.
3. **Environment** tab of the web service:

| Key | Node 1 | Node 2 | Node 3 |
|---|---|---|---|
| `SELF_NODE` | 1 | 2 | 3 |
| `NODE1_URL` / `NODE2_URL` / `NODE3_URL` | the 3 External URLs (same on all) | same | same |
| `FRAG_SPLIT` | 2500 | 2500 | 2500 |
| `ISOLATION` | READ COMMITTED | same | same |

4. Every `git push` redeploys all three automatically.

## Load the data (once, from a laptop that has `financedata` in local MySQL)
```bash
cp .env.example .env     # fill in NODE1_URL..NODE3_URL and SOURCE_* (your local MySQL login)
npm install
npm run load             # all 1,056,320 rows; or: npm run load -- 100000
```
Check in DBeaver: `SELECT COUNT(*) FROM trans;` on each node.

## Run locally (optional)
```bash
docker compose up -d     # 3 Postgres nodes on 5433/5434/5435
# .env: NODEx_URL=postgresql://mco2:mco2pass@localhost:543x/mco2
npm install && npm run load && npm start     # http://localhost:3000
```

## Test cases (for Test.pdf and the report)
```bash
npm run test-cases -- 3  # every case 3 times; CSV + JSON in results/
```
Or the Test Runner tab in the UI. Run them **against the Render nodes** for the final numbers.

## Before the demo
Free Render web services sleep after 15 minutes without traffic, and waking takes about a minute.
Open all 3 app URLs about 5 minutes before presenting.
