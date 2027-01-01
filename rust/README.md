# `dlt` — standalone Rust loader

Working implementation of the Day-0 vertical slice from [`../PLAN.md`](../PLAN.md):
scan → node load → resolve → relationship load → verify → finalize, with exactly-once
batch semantics and owner-grouped contention scheduling.

**Validated against Neo4j 2026.09.0 Enterprise.** See [Results](#results).

---

## Build

```bash
cargo build --release          # binary at target/release/dlt
```

### macOS notes

Two environment quirks hit during development on this machine:

- **`~/Documents` is TCC-restricted**, so `cargo` cannot `getcwd()` there and fails with
  `Could not locate working directory`. Workaround — run cargo from elsewhere:
  ```bash
  cd /tmp && cargo build --release --manifest-path /path/to/rust/Cargo.toml
  ```
- **Xcode license not accepted** makes the default linker fail. Either accept it
  (`sudo xcodebuild -license`) or point at the Command Line Tools, which needs no sudo:
  ```bash
  export DEVELOPER_DIR=/Library/Developer/CommandLineTools
  ```

---

## Quick start

```bash
# 1. Synthetic patient-journey data, plus a matching dlt.toml and model.json
dlt gen --out testrun/data --patients 25000 --encounters 8 --diagnoses 60

# 2. Credentials (never in the config file)
export NEO4J_AUTH='neo4j:yourpassword'

# 3. Check the M0 assumptions hold on your server before trusting anything
dlt --config testrun/dlt.toml doctor

# 4. Show the wave plan derived from model.json — no database needed
dlt --config testrun/dlt.toml plan

# 5. Load, verify, clean up the ledger
dlt --config testrun/dlt.toml load
dlt --config testrun/dlt.toml verify
dlt --config testrun/dlt.toml finalize
```

`load` runs every phase; the phases are also individually runnable
(`scan`, `load-nodes`, `resolve`, `load-rels`). `resume` is an alias for `load` —
committed batches are skipped, so re-running is always safe.

`reset --yes` deletes everything the tool created, in the database and on disk.

---

## Results

Measured on a 16-core laptop against a local Neo4j 2026.09.0 Enterprise, database
`rstest`, with `node_workers=8`, `rel_workers=4`.

### M0 gates — `dlt doctor`

The plan flagged these as "measure, do not assume". All pass on 2026.09:

| Gate | Result |
|---|---|
| `elementId()` round-trip | PASS |
| Marker-only ledger: committed batch visible | PASS |
| Marker can be swept | PASS |
| `collect()` preserves `UNWIND` order | PASS — relevant only in `ledger_store_ids` mode |
| Failed batch leaves no ledger node | PASS — ledger atomicity holds |
| Concurrent disjoint writes | PASS — no contention between owner-grouped partitions |
| `id()` availability | **Still available** (deprecated). i64 ids remain viable. |

That last one resolves an open question in `../PLAN.md` §5: `id()` has not been removed in
2026.09, so the id map can store 8-byte integers rather than ~40-byte elementId strings.
At a billion nodes that is roughly 8 GB versus 40 GB for that column. *This slice still
stores elementId strings* — switching is a worthwhile optimisation, not a correctness fix.

### Throughput — 237,943 nodes + 877,483 relationships

| Phase | Time | Rate |
|---|---|---|
| scan | <1 s | |
| load-nodes | 1 s | ~238k nodes/s |
| resolve | 1 s | 877k rows, 0 dangling |
| load-rels | 7 s | ~125k rels/s |
| **total** | **9 s** | |

Not a benchmark — a single laptop, small batches, modest worker counts, and the loader
and server competing for the same cores. It establishes that the pipeline works at this
shape, not what the ceiling is.

### Exactly-once under a real crash

`SIGKILL` mid-load left 606 batches committed, **3 `INFLIGHT` with genuinely unknown
fate**, and 308 pending. On resume the ledger resolved each correctly:

```
b5625077  marker=1 -> committed: recover, do not replay
c57b2fe2  marker=0 -> not committed: safe to replay
58fe6560  marker=1 -> committed: recover, do not replay
```

Both branches exercised in one crash; final counts exact. A separate test forcing *every*
chunk back to `INFLIGHT` recovered all batches with zero duplicates.

### Ledger cost

The marker carries no payload and is swept once the batch is durably recorded locally.
Measured across a 915-batch relationship load, resident markers stayed between **28 and
188** rather than accumulating to 915, and finished at 0.

Keeping markers for the whole run — the earlier design — would have accumulated:

| | this run (1.1M ids) | at 1B nodes + 5B rels |
|---|---|---|
| as elementId strings | 45 MB | **240 GB** |
| as `i64` | 9 MB | **48 GB** |

Sweeping removes the accumulation. What remains is transient write amplification, and it
is paid only where it buys something: **node markers carry their ids, relationship markers
do not.** Relationships have no mapping to rebuild, so for the larger dataset the array
is pure overhead; nodes need it, because the surrogate is never written to the graph and a
lost response would otherwise strand the mapping.

Verified end to end: a `SIGKILL` during the node phase left 65,260 nodes in the database
but only 65,060 in the id map. Resume rebuilt the missing 200 mappings from the marker and
finished at exactly 237,943 nodes.

### Structural validation

```
chain heads with an inbound NEXT     0      (FIRST_ENCOUNTER is really the head)
chain tails with an outbound NEXT    0      (LAST_ENCOUNTER is really the tail)
patients with riskScore          20,000     absent, not null, on the other 5,000
diagnosis degree           55,309 … 3,525   15x skew the scheduler absorbed
```

---

## Resilience

A load is a controlled operation that may run for hours, so batch failures and server
failures are classified separately and given opposite policies:

| Class | Policy |
|---|---|
| Batch failure (deadlock, lock timeout) | bounded `max_retries` with backoff |
| Server unavailable (restart, partition) | wait and probe for `unavailable_window`, **not** charged to the retry budget |
| Terminal (syntax, constraint, auth) | no retry |

Tested by proxying the Bolt port and dropping it for 100 seconds mid-load — longer than
the driver's own internal retry budget:

```
WARN  bolt://localhost:7999 is not answering — waiting up to 240s
INFO  connected after 121.857496625s
INFO  nodes: 122/122 chunks committed, 0 failed, id map holds 237943 keys
      nodes in database: 237943
```

Two findings from that test: the driver connects **lazily**, so `Graph::connect`
returning `Ok` proves nothing and the wait loop must probe liveness; and connection-time
waiting is the case that matters most, because on resume the operator typically restarts
the loader while Neo4j is still booting.

## Isolation

Loads are expected to run with no concurrent application transactions — the contention
design assumes this loader's partitions are the only writers. `dlt doctor` reports other
active transactions and warns rather than refusing:

```
[INFO] concurrent transactions            none — the loader has the database to itself
```

## Day-1 (incremental) loading

Opt-in via `[day1] enabled = true`. Off by default — a Day-0 load pays nothing for it.

**Day-1 is treated as independent of Day-0, not layered on it.** The graph may have
changed in between: other writers, deletions, a restore. And because Neo4j reuses
element ids after deletion, an inherited id map is worse than no map — a stale entry can
point at a *different* node that now occupies that id, and relationships would be
attached to it silently. So `sync-ids` discards the old map and rebuilds it from the
database, and a Day-1 load refuses to start without one.

```bash
dlt --config cfg.toml sync-ids      # fresh map from the database
dlt --config cfg.toml load          # skips what exists, MERGEs what may already connect
```

| Setting | Default | |
|---|---|---|
| `day1.enabled` | `false` | master switch |
| `day1.require_sync` | `true` | refuse to load without a fresh `sync-ids` |
| `day1.skip_existing_nodes` | `true` | a key already in the map is already in the graph |
| `day1.merge_existing_pairs` | `true` | MERGE when both endpoints pre-date this run |
| `day1.validate_surrogates` | `true` | sample the feed against the map before loading |

### Only indexed labels are looked up

This is the rule that keeps an incremental load proportional to the feed rather than to
the graph:

> **A label is looked up if and only if it is indexed. Every row of an unindexed label
> is treated as new.**

That is not a performance shortcut with a correctness caveat — it follows from why the
label is unindexed in the first place. Temporal labels (`Encounter`, `Transaction`,
`Event`) are never fetched individually by the application either; they are reached by
traversing from their context node. Indexing them so the *loader* can find them would
cost more than the entire load: measured at 30 minutes versus 8 hours for a billion
nodes.

A source is looked up when `indexed = true`, which defaults to the model's policy
(`Model::should_index` — any label with an `owner` is temporal, so not indexed).

```
INFO  not looked up (no index, so never deduplicated — their rows are
      treated as new): Encounter
INFO  Diagnosis: seeking 20 of 20 referenced keys
INFO  Patient:   seeking 3100 of 3000 referenced keys
INFO  sync complete: 3145 keys referenced by the feed, 3045 already in the
      database, 100 new
```

On the test graph this cut the keys `sync-ids` has to resolve from 16,972 to **3,145** —
the temporal label was 82% of the work and none of the value.

**The consequence, stated plainly:** an incremental feed must carry only *new* rows for
unindexed labels. Replaying an overlapping feed duplicates them, and nothing will catch
it. The loader warns at every incremental load:

```
WARN  incremental load: Encounter will not be deduplicated (no index, so not
      looked up). Every row becomes a new node — the feed must carry only new
      rows for these labels.
```

If a label genuinely needs deduplicating, opt in explicitly — set `indexed = true` and
create the index. `sync-ids` verifies the index exists and warns loudly if it does not,
because a missing one silently turns every seek into a label scan.

#### The one case this rule cannot serve: extending an existing chain

A relationship whose endpoint is an unindexed node *already in the graph* cannot be
resolved, because resolving it is exactly the lookup that was ruled out. Concretely:
appending today's encounter to a patient's existing chain needs
`(yesterday's Encounter)-[:NEXT]->(today's)`, and yesterday's encounter is not in the
feed and not findable.

These rows are **rejected with a warning**, never silently dropped — `on_dangling_rel`
governs it, and the default is `reject`:

```
WARN  NEXT: 14 dangling relationship rows (rejected)
INFO  resolve complete: 58298 rows, 14 dangling
```

Three ways to handle it, cheapest first:

1. **Emit chains whole per owner.** If ETL groups a patient's encounters into one feed,
   a chain never spans loads. This is usually free to arrange and is what the
   owner-grouped batching already assumes.
2. **Re-anchor from the context node** instead of from the previous encounter — keep the
   chain reachable via `(:Patient)-[:LAST_ENCOUNTER]->(:Encounter)` and let ETL target
   the patient, which *is* indexed.
3. **Index the label** (`indexed = true`), accepting the load cost, if neither fits.

Resolving an unindexed endpoint by traversing one hop from its indexed owner is the
natural fourth option and is not implemented — it needs the model to declare which
relationship anchors the chain.

### Finding an existing node

For the labels that *are* looked up: relationship rows reference the ETL surrogate
(`P-0000042`), but a stored node is findable only by a real property — the surrogate is
deliberately never written to the graph. `surrogate_template` bridges that:

```toml
[[nodes]]
label              = "Patient"
pk_field           = "mrn"
surrogate_template = "P-{mrn}"     # must reproduce the key the feed uses
```

`sync-ids` inverts the template to recover the property value, then seeks on it —
batched `UNWIND $pks ... MATCH (n:Patient) WHERE n.mrn IN ...`. It only falls back to
scanning the label when the feed references most of it anyway, where a single scan beats
many seeks.

If the surrogate is not derivable from any stored property — common, since ETL
surrogates are often positional — set `store_key = true` and use
`surrogate_template = "{nodeKey}"`. **This is a Day-0 decision**: a label whose surrogate
is neither derivable nor stored cannot be deduplicated later, whatever its index.

### Relationship routing

Classified per row at resolve time, so a batch is never a mix:

| both endpoints pre-existing | `cardinality` | action |
|---|---|---|
| yes | `unique_pair` | **MERGE** — may already connect |
| yes | `multi` | CREATE |
| either endpoint new | any | **CREATE** — cannot already exist, so no lookup |

That last row is the brief's original rule and is what keeps Day-1 cheap: the expensive
case is avoided whenever anything is new.

### Tested

Day-0 of 3,000 patients, then 50 patients deleted externally, then a Day-1 feed of 3,500:

```
sync-ids      2,950 patients + 20 diagnoses + 25 providers recovered
              (the 50 deleted are correctly absent)
validation    Patient: 75% of sampled keys already known
result        3,500 patients, 3,500 distinct — 2,950 skipped,
              50 recreated, 500 new
```

Replaying an **identical** feed, the hardest idempotence case:

```
              16,388 nodes -> 16,388      0 created
              56,440 rels  -> 56,440      0 created
all five relationship types classified 100% MERGE
```

### Two failure modes this surfaced, both now guarded

- **A wrong `surrogate_template` duplicates silently.** `"P-{mrn}"` produced
  `P-MRN00000042` while the feed used `P-0000042`; nothing errored and 2,950 patients
  were duplicated. `validate_surrogates` now samples the feed and reports the match rate.
- **An undeclared `cardinality` duplicates silently.** `FIRST_ENCOUNTER` had none, so it
  defaulted to CREATE and a replay produced 3,000 duplicate pairs. Day-1 now warns for
  every type without an explicit `cardinality`.

## What is implemented vs. what the plan specifies

| Plan feature | Status |
|---|---|
| Deterministic byte-range chunking | done |
| In-transaction ledger, exactly-once, resume | done, crash-tested |
| Owner-grouped wave planning from `model.json` | done |
| Hot-side partitioning for dimension-facing types | done |
| Consistent lock ordering (sort by endpoint id) | done |
| Sequential-within-partition, concurrent-across | done |
| Property-less relationship fast path | done |
| Sparse properties (absent ≠ null) | done |
| Dangling-reference policy | done |
| Short-lived markers + continuous sweeping | done, crash-tested |
| Ids on node markers, bare markers for rels | done, crash-tested |
| Pre-existing index/constraint detection | done |
| Surrogate key kept out of the graph | done |
| Transient-error retry with backoff | done |
| Server-unavailable wait/probe, connect-time included | done, outage-tested |
| `recover_from_ledger` for ephemeral disk | done, state-loss tested |
| Concurrent-transaction (isolation) pre-flight | done |
| **DuckDB id map / out-of-core join** | not done — in-memory + TSV spill (`small` tier) behind the same `IdResolver` boundary |
| **Parquet intermediate** | not done — JSONL, so the intermediate stays inspectable |
| **Streaming JSON→PackStream transcode** | not done — builds a `serde_json::Value` first (`../PLAN.md` §4 M0 gate 4) |
| **AIMD adaptive concurrency** | not done — fixed worker counts |
| **Supernode lanes** | not done |
| **LLM advisor (`advise`), `profile`, `explain-run`** | not done |


The four "not done" items that matter for scale are the DuckDB resolver, Parquet,
the streaming transcode, and AIMD. Everything load-bearing for *correctness* is
implemented and tested.

---

## Layout

```
src/
├── main.rs       CLI and phase dispatch
├── config.rs     dlt.toml
├── model.rs      model.json — ownership, dimensions, property schemas
├── control.rs    SQLite batch state machine, content-addressed batch ids
├── idmap.rs      IdResolver trait + in-memory/TSV implementation
├── neo.rs        Bolt access, JSON→PackStream, the ledger protocol
├── scan.rs       byte-range chunking
├── nodes.rs      node load with exactly-once recovery
├── planner.rs    wave + partition planning from the model
├── resolve.rs    key→elementId join, partition, sort
├── rels.rs       relationship load, wave by wave
├── verify.rs     count reconciliation, finalize, reset
├── doctor.rs     M0 gate validation
└── datagen.rs    synthetic patient-journey generator
```

## Known gaps

- `elementId` strings are stored rather than i64 ids (see M0 note above).
- The id map is held entirely in memory; fine to a few tens of millions of nodes,
  which is the `small` tier the `IdResolver` boundary exists to let you replace.
- `resolve` reads each relationship source file fully into memory per type.
- No progress bars; `--verbose` gives per-batch tracing.
