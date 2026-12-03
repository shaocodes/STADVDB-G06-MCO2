# 20-minute demo script

Open one node's app URL in the browser; keep DBeaver connected to all 3 nodes.

| Time | Show | Key points |
|---|---|---|
| 0:00–2:00 | Architecture slide | 3 Render Postgres DBs (separate servers), same schema, central = all rows, horizontal fragmentation on account_id |
| 2:00–5:00 | **Cluster tab**, `sql/schema.sql`, `src/fragment.js`, DBeaver `COUNT(*)` | Node 1 = Node 2 + Node 3 ✓. Why account_id: never updated, so rows never move; split 2500 balances the two fragments |
| 5:00–8:00 | Algorithm slide + `src/replication.js` header | Multi-master; lock order Node 1 → fragment; version numbers; replication_log written in the same local transaction; retry on serialization failure |
| 8:00–12:00 | **Concurrency tab**: Case 1, Case 2 (READ COMMITTED vs REPEATABLE READ), Case 3 | Timeline: non-repeatable read under RC, none under RR; Case 3 final = initial + 100 + 50 (no lost update) |
| 12:00–13:00 | Results tables from `results/` | Isolation choice with throughput + retry numbers |
| 13:00–15:00 | Recovery algorithm slide | Outbox log → PENDING → replay in log order, idempotent version check, background recovery every 5 s |
| 15:00–18:00 | **Failure tab** Cases 1→2 and 3→4 | Pending logs grow, data still readable from the surviving replica, node returns, pending → 0, copies identical |
| 18:00–20:00 | Insights & limitations | See below |

## Insights (confirm with your own cloud results)
- Row locks (SELECT … FOR UPDATE, always taken in the same node order) prevent lost updates at
  every isolation level. The isolation level mostly changes what **readers** see.
- PostgreSQL treats READ UNCOMMITTED as READ COMMITTED, so no dirty reads were observed at any level.
- READ COMMITTED: non-repeatable reads possible, but **no aborted transactions**.
  REPEATABLE READ / SERIALIZABLE: no read anomalies, but PostgreSQL aborts conflicting writers
  (serialization failures) and they must be retried. In local tests this cost 4–6 retries per
  ~30 writes, so READ COMMITTED supported the highest volume of concurrent transactions while
  replicas stayed consistent. Verify with your Render numbers.
- Writing the replication log in the same local transaction means a committed write is never
  lost, even when the other replica fails mid-replication.

## Limitations
- 2 copies per row; while a node is down its copy is stale until recovery (eventual consistency window)
- Global lock order depends on the central node; with it down, writers on a fragment rely on that node's local locks only
- Failures are simulated at the application level (Render databases can't be stopped on demand)
- Free-tier cloud: cold starts and shared hardware add noise to timing measurements

## Before demo day
- [ ] 3 Render DBs + 3 web services live, env vars set, data loaded (Cluster tab shows ✓)
- [ ] `npm run test-cases -- 3` run against Render; CSVs and screenshots saved
- [ ] Screen recording of a full demo run as backup
- [ ] Open all 3 URLs 5 minutes before presenting
- [ ] Every member can explain `write()` and `recover()` in `src/replication.js` in their own words
