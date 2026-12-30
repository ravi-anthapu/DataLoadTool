# Full 1e9-row load into Aura — runbook

Config: [`dlt-aura.toml`](dlt-aura.toml) · model: [`model.json`](model.json)

The config is heavily commented; this is the operating sequence.

---

## Before you start

| | |
|---|---|
| Aura storage | **~250 GB** provisioned (store ~165 GB + tx logs + headroom) |
| Writer host | VM **in Aura's cloud region**, not a laptop |
| Writer disk | local, persistent, ~1 GB (control DB + id map) |
| Writer binary | Linux build of `dlt` — cross-compile or build on the VM |
| Input data | `cpg_jsonl/customer/`, `cpg_jsonl/productgroup/`, `customer_product_group/cp.csv` (18 GB) |

Fill in two things:

```bash
# in dlt-aura.toml
uri = "neo4j+s://<your-id>.databases.neo4j.io"

# in the shell — never in the file
export NEO4J_AUTH='neo4j:<password>'
```

---

## Step 1 — check the connection (2 minutes)

```bash
dlt --config dlt-aura.toml doctor
```

`doctor` performs real writes, so it validates TLS, credentials, the IP allowlist, write
permission and server capabilities in one go — worth doing before a multi-hour run even
though none of it is expected to fail.

**You will see this warning. Ignore it:**

```
WARN This driver does not yet implement client-side routing.
     It is possible that operations against a cluster (such as Aura) will fail.
```

neo4rs logs it for any `neo4j+s://` URI. There is no ROUTE machinery in the driver at
all; it opens a direct Bolt connection to the host in the URI, which is exactly what
Aura's single-database, single-primary endpoint wants.

| Result | Action |
|---|---|
| 6 passed, 0 failed | proceed |
| connection timeout | Aura IP allowlist is blocking this host |
| auth failure | check `NEO4J_AUTH` is `user:password` |

Also check `concurrent transactions` in the output — the load expects an idle database.

---

## Step 2 — scan (a few minutes)

```bash
dlt --config dlt-aura.toml scan
```

Walks 18 GB to find newline boundaries and registers ~100,000 chunks. Purely local;
Aura is not touched. Safe to re-run.

Expect: `scan complete: 1001010000 node rows, 0 relationship rows`

---

## Step 3 — load

```bash
nohup dlt --config dlt-aura.toml load-nodes > load.log 2>&1 &
```

Two waves, automatically ordered:

- **wave 0** — 1,010,000 Customer and ProductGroup nodes, ~10 s, builds the id map
- **wave 1** — 1e9 bridge rows; each creates a Summary node and both its relationships
  in one transaction

There is no separate relationship phase and no `resolve` step. That is the point of
bridge mode: one pass, and Summary never enters the id map.

**Expected duration:** 2.8 h if Aura sustains the 100,000 rows/s measured locally;
5–6 h is the realistic planning figure once network round trips are in the path.

---

## Monitoring

```bash
# progress
sqlite3 state-aura/control.sqlite \
  "SELECT state, count(*) FROM chunk WHERE entity='Summary' GROUP BY 1;"

# contention — if max_attempts climbs above 1, batches are deadlocking
sqlite3 state-aura/control.sqlite \
  "SELECT max(attempts), sum(attempts>1), count(*) FROM chunk WHERE entity='Summary';"

tail -f load.log
```

On the 2M-row trial `max(attempts)` was **1** with zero retries, because `cp.csv` is
sorted by customer so batches partition naturally. If that changes on Aura, lower
`node_workers`.

---

## If it stops

Everything is resumable. Re-run the same command:

```bash
dlt --config dlt-aura.toml load-nodes
```

Committed batches are skipped; batches of unknown fate are resolved against the Neo4j
ledger rather than guessed at. Nothing is ever replayed that already committed.

A server restart or network partition is waited out automatically for up to
`unavailable_window` (60 m) without consuming the retry budget, including at connection
time — so a restart mid-load does not need you.

---

## Step 4 — verify and finish

```bash
dlt --config dlt-aura.toml verify
dlt --config dlt-aura.toml finalize --create-indexes
```

Expected final state:

```
Customer            1,000,000
ProductGroup           10,000
Summary         1,000,000,000
HAS_SUMMARY     1,000,000,000
FOR_PRODUCT_GROUP 1,000,000,000
```

`finalize` removes any remaining ledger markers and creates indexes on
`Customer(customerId)` and `ProductGroup(productId)` only. **`Summary` is deliberately
not indexed** — it is reached by traversing from its Customer and never looked up
directly, and it is 1e9 of the 1.00101e9 nodes. Indexing it would dominate the load
(measured elsewhere: 1B nodes in 30 min unindexed versus 8 hours with two indexes).

Sanity checks:

```cypher
MATCH (s:Summary) WHERE NOT (:Customer)-[:HAS_SUMMARY]->(s) RETURN count(s);  // 0
MATCH (s:Summary) WHERE NOT (s)-[:FOR_PRODUCT_GROUP]->() RETURN count(s);     // 0
```

---

## Known risks

| Risk | Likelihood | Mitigation |
|---|---|---|
| Aura storage exhausted | Medium | Provision ~250 GB before starting; `verify` will show a short count |
| Transaction memory limits on a small tier | Low | Lower `node_batch_rows` to 5000 |
| Round-trip latency dominates | Medium | Run the writer in Aura's region; raise `node_workers` |
| Deadlocks on ProductGroup supernodes | Low | Zero observed on 2M rows; lower `node_workers` if `attempts` climbs |

---

## What has and has not been tested

**Tested on a local Neo4j 2026.09 Enterprise:** bridge mode correctness (every Summary
with both relationships, values round-tripping), wave ordering, 100,000 rows/s on 2M
real rows with zero retries, exactly-once recovery from `SIGKILL`, and this exact config
structure end to end on a 1,000-row slice.

**Not tested:** Aura itself, the full 1e9 volume, and sustained throughput as the store
grows.
