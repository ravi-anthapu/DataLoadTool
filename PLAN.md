# DataLoadTool (`dlt`) — Build Plan

A Rust application for bulk-loading large datasets into Neo4j over Bolt using `CREATE`,
with exactly-once batch semantics, a durable nodeKey→nodeId map, and a contention-aware
relationship scheduler driven by the data model.

---

## 0. Assumptions and scope

Confirmed with the user:

- **Node keys are globally unique across all labels.** An upstream ETL guarantees this.
  This is a significant simplification: the key→id map is one flat table, and relationship
  resolution is a plain two-sided equi-join with no label inference.

Assumed (stated here so they can be corrected):

- **Self-managed Neo4j** (confirmed). Server configuration is ours to tune, there are no
  managed-service caps on connections or transaction duration, and server-side metrics
  and logs are directly accessible. The load runbook in Section 10 is therefore a real
  deliverable rather than a footnote, and `explain-run` can correlate client-side metrics
  against server-side ones. Edition (Enterprise vs Community) is not load-bearing —
  nothing in this plan depends on an Enterprise-only feature. The loader still probes
  version and capabilities at startup, since the Section 4 statements are version-
  sensitive.
- **Scale is a configuration input, not a baked-in assumption.** The config declares the
  expected volume and a memory budget, and the app selects the persistence and join
  strategy from it (Section 5, *Scale tiers*). `medium` (~1B nodes / ~5B relationships) is the default
  tier and the one every example below is sized against.
- **`nodeKey` is an ETL-generated load surrogate, not a business primary key.** It exists
  to drive this load and is deliberately **not written to the graph**. The real primary
  key lives inside `properties` and is what the application indexes and queries. This
  matters in two places: the key→id map is keyed on the surrogate and lives entirely
  outside the database, and the Day-1 lookups in Section 9 must go through the *real*
  key, not the surrogate.
- **"No indexing" is an empirical result, not a preference.** Measured on real data:
  **1B nodes with 4 properties loaded in 30 minutes on 24 threads; the same load with
  2 indexes already present took 8 hours** — a 16× penalty, the difference between
  fitting a maintenance window and not.

  The policy is **per-label**, because the need for an index is per-label. *Temporal*
  nodes — encounters, transactions, events — are only ever reached by traversing from
  their context node and are never looked up individually, so they need no index ever.
  *Context* nodes (customer, product, diagnosis) are queried directly and do. Temporal
  nodes typically outnumber context nodes **~100:1**, so indexing only the context
  labels keeps ~99% of the volume on the fast path and still serves every query.

  In the model file this is the `indexed` flag, derived by default from ownership: a
  label with an `owner` is temporal and is not indexed. `dlt finalize --create-indexes`
  creates exactly the ones that are wanted and reports what it skipped.
- **No indexes are created by this tool during the load.** One tiny
  internal index on the batch-ledger label is required for crash recovery (Section 4);
  it covers only ledger nodes and is dropped at finalize. **Some labels may already carry
  an application index or uniqueness constraint before the load begins** — that is
  legitimate, but `CREATE` then maintains those indexes as it writes, and a uniqueness
  constraint can reject an entire batch. The loader detects and reports them at startup
  rather than letting it surface as unexplained slowness.
- Input files are JSON Lines, optionally compressed (`.gz`/`.zst`), immutable for the
  duration of a run.
- **A load is a controlled operation, run in isolation.** Customers are advised to run
  bulk loads with no concurrent application transactions. This is a reasonable
  compromise rather than a hard requirement, and it is what the contention design in
  Section 7 assumes: that this loader's own partitions are the only writers. An
  application transaction running alongside can deadlock against batches that are
  otherwise disjoint by construction. `dlt doctor` reports other active transactions;
  it warns rather than refuses.
- **Runs are expected to survive transient infrastructure failure** — a server restart,
  a network partition — and to be resumable after anything worse. This is a distinct
  requirement from batch-level retry and is handled separately; see Section 4,
  *Resilience*.

---

## 1. Architecture

A six-phase pipeline. Phases 2–5 overlap: relationship resolution for a type starts as
soon as both of its endpoint labels finish loading.

```
  ┌──────────┐   ┌──────────┐   ┌───────────┐   ┌───────────┐   ┌──────────┐   ┌──────────┐
  │ 0 Plan   │──▶│ 1 Scan   │──▶│ 2 Nodes   │──▶│ 3 Resolve │──▶│ 4 Rels   │──▶│ 5 Verify │
  │ config + │   │ chunk    │   │ CREATE    │   │ join via  │   │ CREATE   │   │ counts + │
  │ model +  │   │ files to │   │ + ledger  │   │ DuckDB →  │   │ by wave/ │   │ finalize │
  │ strategy │   │ offsets  │   │ → id map  │   │ Parquet   │   │ partition│   │ ledger   │
  └──────────┘   └──────────┘   └───────────┘   └───────────┘   └──────────┘   └──────────┘
                                      │               ▲                │
                                      └── id map ─────┘                │
                                                                       │
  control plane (SQLite): batch state machine, run metadata ◀──────────┘
  data plane (DuckDB):    key→id map, resolution joins, statistics
```

### Process model

- **Tokio** runtime for all Bolt I/O (network-bound, thousands of in-flight batches).
- **Rayon** pool for CPU-bound work (JSON parsing, sorting, hashing), sized separately
  from the I/O concurrency. These two are tuned independently — conflating them is the
  usual reason Rust loaders plateau.
- A bounded MPSC channel between parse and send stages provides natural backpressure.
- One dedicated DuckDB writer task fed by MPSC. Funnelling all appends through a single
  writer using the Appender API avoids every question about DuckDB write concurrency and
  still sustains millions of rows/sec.

### Crate selections

| Concern | Choice | Notes |
|---|---|---|
| Bolt driver | `neo4rs` | **Highest-risk dependency — validated in M0.** Fallbacks: the HTTP Query API (`/db/{db}/query/v2`, Neo4j 5.23+), or a hand-rolled PackStream client. |
| Async runtime | `tokio` | multi-thread scheduler |
| CPU pool | `rayon` | parsing, sorting, union-find |
| JSON | `sonic-rs` **lazy/streaming API** (fallback `simd-json`) | Used to transcode straight to PackStream without a DOM — see §4, *Properties*. A `serde_json::Value` per row is the thing to avoid. |
| Columnar store / join | `duckdb` (bundled) | out-of-core hash join, Parquet I/O |
| Control store | `rusqlite` (WAL) | batch state machine |
| Columnar files | `parquet` + `arrow` | resolved relationship files |
| Hashing | `xxhash-rust` (xxh3), `blake3` | partitioning; batch identity |
| Bitmaps | `roaring` (`RoaringTreemap` for u64) | node-level overlap tests between rel types |
| CLI / config | `clap`, `serde` + `toml`, `figment` | layered config + env overrides |
| Observability | `tracing`, `metrics` + Prometheus exporter, `indicatif` | |
| Errors | `thiserror` (library), `anyhow` (binary) | |
| Files | `memmap2`, `zstd`, `flate2` | chunked reads, compressed input |

---

## 2. Configuration

Two files, deliberately separated by who owns them.

**`dlt.toml`** — human-authored. Describes *what* to load.

```toml
[run]
name = "day0-prod"

[neo4j]
uri          = "neo4j://neo4j-prod:7687"
database     = "neo4j"
auth_env     = "NEO4J_AUTH"          # credentials never inline
max_connections = 64
tx_timeout   = "120s"

[concurrency]
node_workers  = 32                   # in-flight node transactions
rel_workers   = 16                   # in-flight rel transactions
parse_threads = 16                   # rayon pool

[batching]
node_batch_rows = 10_000
rel_batch_rows  = 5_000              # raised per-type for property-less rels, see §6
max_batch_bytes = "8MiB"             # hard cap, prevents tx-memory blowups
adaptive        = true               # AIMD controller, see §7

[scale]
tier          = "auto"               # auto | small | medium | large  — see §5
est_nodes     = 1_000_000_000        # used by `auto`; refined by actual scan counts
est_rels      = 5_000_000_000
memory_budget = "64GiB"              # ceiling for resolution joins and in-memory shards
spill_dir     = "state/spill"

[storage]
control_db   = "state/control.sqlite"
data_db      = "state/data.duckdb"
resolved_dir = "state/resolved"
key_mode     = "auto"                # auto | full | hash128 — defaulted by tier (§5)

[safety]
ledger             = true
ledger_store_ids   = true            # ids on node markers only; see §4
ledger_sweep_every = 200             # bulk-delete committed markers every N batches
on_dangling_rel    = "reject"        # reject | skip | fail
on_schema_drift    = "reject"        # reject | widen | fail  (see §6)
max_retries        = 5               # bounded: batch-level failures (deadlock, timeout)
unavailable_window = "30m"           # unbounded-ish: wait out a server restart
probe_interval     = "10s"           # how often to poll a server that is down
recover_from_ledger = false          # true on ephemeral compute; see §4

[[nodes]]
label       = "Customer"
files       = ["data/customer/*.jsonl.zst"]
key_field   = "nodeKey"              # ETL load surrogate, NOT written to the graph
props_field = "properties"
pk_field    = "customerId"           # the real primary key, inside properties
additional_labels_field = "additionalLabels"

[[relationships]]
type  = "HAS_SUMMARY"
files = ["data/has_summary/*.jsonl.zst"]
```

**`strategy.toml`** — generated by `dlt plan` (and optionally refined by `dlt advise`,
Section 8), reviewed by a human, checked into version control. Describes *how* to load.
Keeping it separate means the execution strategy is diffable, reviewable, and reproducible
across runs — and that the LLM advisor writes to a file a human signs off on rather than
steering the loader directly.

```toml
[[wave]]
id = 1
types = ["HAS_SUMMARY"]
  [wave.HAS_SUMMARY]
  partition_by  = "start"            # start | end | component | root:<Label>
  partitions    = 32
  batch_rows    = 5_000
  supernode_lane = true
  reason = "Customer is hot side (p99 degree 4.1k); summary appears once per row"
```

### Data model file, extended

The model in the context file gives labels and `(startLabel, endLabel, type)` triples.
That is enough for conservative label-level scheduling but not for the good strategies.
Two optional additions unlock most of Section 7:

```jsonc
{
  "nodes": [
    { "label": "Patient",
      "properties": {
        "mrn":       { "type": "string" },
        "birthDate": { "type": "date" },
        "deceased":  { "type": "boolean" },
        "riskScore": { "type": "double" }
      }
    },
    { "label": "Encounter", "owner": { "type": "FIRST_ENCOUNTER", "from": "Patient" } },
    { "label": "Diagnosis", "dimension": true }
  ],
  "relationships": [
    { "type": "NEXT", "startLabel": "Encounter", "endLabel": "Encounter",
      "shape": "chain", "cardinality": "unique_pair" },
    { "type": "HAS_DIAGNOSIS", "startLabel": "Encounter", "endLabel": "Diagnosis",
      "shape": "hub_dimension", "hotSide": "end", "cardinality": "unique_pair" }
  ]
}
```

- **`owner`** — the relationship that attaches a label to its owning root entity. Lets the
  planner prove that an entire subgraph is private to one root and therefore trivially
  parallelisable.
- **`dimension: true`** — a shared lookup label; its nodes are expected supernodes.
- **`shape`** — `chain | hub_dimension | unique_pair_bridge | calendar_chain | generic`.
  Matches the pattern catalog in Section 8.
- **`cardinality`** — `unique_pair | multi`. Unused in Day 0; load-bearing for Day 1 (§9).
- **`properties`** — the declared property schema for a label (or relationship type).
  **This declares the set of *permitted* keys and their types — not a set of required
  keys.** Every property is optional per row by default; mark one `"required": true` to
  make its absence an error. Absence is the normal case and is never materialised (§4,
  *Sparse properties*). A key not in the schema is drift, handled per `on_schema_drift`.
  Types are Neo4j types, not JSON types — which is how `date`/`datetime`/`long` vs
  `double` get resolved unambiguously. `dlt infer-schema` bootstraps this block from a
  sample for hand-editing; it is a starting point, not an authority.

All of these are optional. When absent, the planner derives equivalents from data
statistics (Section 7). The model file is an accelerator and a cross-check, never a
requirement.

---

## 3. Phase 1 — Scan and chunk

Each input file is split into **byte-range chunks** aligned to newline boundaries, sized
to yield roughly `batch_rows` records. A chunk is identified by
`(file_path, file_len, file_mtime, start_offset, end_offset)`.

This is the foundation for everything that follows: a chunk is **deterministically
re-readable**, which is what makes crash recovery cheap (Section 4) and resume free. The
scan also records per-file row counts for the verification phase.

Chunks are recorded in SQLite once; resuming a run skips the scan entirely if the file
fingerprints still match. A changed fingerprint on a resume is a hard error, not a
silent re-scan — the key→id map and the ledger both assume input immutability.

---

## 4. Phase 2 — Node loading with exactly-once semantics

### Why nodes need no scheduling

Creating a fresh node takes no lock that another node-creating transaction contends on.
The real limits are client CPU (JSON parsing), server write throughput, checkpoint
pressure, and transaction-state memory. So there is **no need to stage label-by-label for
correctness** — one global worker pool over a queue of all node chunks, bounded by
`node_workers`, is simpler and strictly faster than the staged approach in the brief.

The staged idea does have a different, real benefit, which the plan keeps: **completion of
a label unblocks relationship resolution for every type that touches only completed
labels.** The scheduler orders the node queue to finish the labels that unblock the most
relationship work soonest, so Phase 3 starts while Phase 2 is still running. Same
intuition as the brief, better reason.

### The load statement

```cypher
UNWIND $rows AS row
CREATE (n:Customer)
SET n = row.props
WITH collect(id(n)) AS ids
CREATE (:_DltBatch { batchId: $batchId })   -- marker only, see below
RETURN ids
```

Two things are happening here, and the second is the important one.

1. `RETURN ids` hands back the generated node ids in the same transaction that created
   them — this is how the key→id map is populated, with no read-back and no index.
2. The `_DltBatch` ledger node is created **in the same transaction as the data**. Its
   existence is therefore exactly equivalent to the batch having committed. This is what
   makes requirement 6 solvable.

### The marker is short-lived, and that changes the cost calculus

An earlier version of this design kept the ledger node for the whole run, carrying the
generated id array. At 1B nodes and 5B relationships that is 6B ids written a second time
— ~48 GB as `i64`, ~240 GB as elementId strings — accumulating in Neo4j for the duration.

The fix is not to drop the array. It is to **delete the marker as soon as the batch is
durably recorded locally**. Markers are swept in bulk, one transaction per few hundred,
which keeps the ledger's resident size proportional to *in-flight* work rather than to the
whole run — measured at 28–188 resident markers across a 915-batch load, and 0 at the end.

Once the marker is transient, the array stops being a storage problem and becomes a
transient write-amplification one: roughly 9% on top of a node batch's writes, freed
within seconds. That is a different and much smaller cost, and it is worth paying where it
buys something.

**The ordering invariant everything rests on:** a marker is deleted only *after* the local
store records `COMMITTED`. Given that, for any batch the local store does not consider
committed, marker-absent unambiguously means "did not commit". Violate the ordering and
that inference breaks — and with `CREATE`, a wrong inference duplicates data.

Sweeping is best-effort; correctness never depends on it, only storage does. A crash
mid-sweep leaves stragglers that `finalize` removes.

### Ids on node markers, not on relationship markers

| Phase | Marker contents | Why |
|---|---|---|
| **Nodes** | `{batchId, ids}` | A committed batch whose response was lost has its mapping nowhere else — the surrogate `nodeKey` is never written to the graph, so the nodes cannot be found through it. The array makes *every* node batch self-recovering, for every label, with no dependency on a natural primary key existing or being indexed. |
| **Relationships** | `{batchId}` | The rel phase only ever asks whether a batch committed; there is no mapping to rebuild. The array would be pure overhead — on the larger of the two datasets. |

This split was reached by first building the natural-primary-key alternative and then
discarding it. Recovering ids by looking the batch's rows up via an indexed business key
works, but it needs `pk_field` configured *and* indexed, it cannot help labels with no
natural key, and it adds a whole repair path for a case the id array handles in one line.
Writing ~8 bytes per node onto a marker that is deleted seconds later is the simpler
trade. `safety.ledger_store_ids = false` turns it off for anyone who disagrees.

**Verified:** a `SIGKILL` during the node phase left 65,260 nodes in the database but only
65,060 in the id map — one batch committed without its response recorded. Resume rebuilt
the missing 200 mappings from the marker and finished at exactly 237,943 nodes, no
duplicates.

### The exactly-once protocol

`batch_id = blake3(config_fingerprint ‖ file_path ‖ file_len ‖ mtime ‖ start ‖ end)` —
content-addressed and stable across runs.

State machine in SQLite (WAL, fsync on transition into `INFLIGHT`):

```
PENDING ──▶ INFLIGHT ──┬──▶ COMMITTED      (server acked; ids persisted)
                       ├──▶ FAILED          (definite: rejected before commit)
                       └──▶ UNKNOWN         (indeterminate: timeout / socket drop)
```

The only hazard with `CREATE` is replaying a batch that actually committed. That can only
happen from the `UNKNOWN` state, and `UNKNOWN` is resolved deterministically:

```cypher
MATCH (b:_DltBatch { batchId: $batchId }) RETURN count(b) > 0
```

- **Marker found** → the transaction committed. Mark `COMMITTED`, do not replay. For
  relationships that is the end of it. For nodes, the mapping comes from the local store
  if it was persisted, or from a `pk_field` repair pass if it was not.
- **Not found** → the transaction did not commit. Mark `FAILED`, replay safely.

Two invariants make this sound, and both are about ordering:

- `INFLIGHT` is fsynced *before* the request is sent, so there is no window where a batch
  is in flight but unrecorded.
- A marker is deleted *after* the local `COMMITTED` record is durable, so marker-absent
  cannot be confused with marker-already-swept.

A single index supports recovery:

```cypher
CREATE INDEX _dlt_batch IF NOT EXISTS FOR (b:_DltBatch) ON (b.batchId)
```

It indexes only ledger nodes (one per batch, ~100k entries for a 1B-node load), so it has
no measurable effect on bulk write throughput. `dlt finalize` deletes the ledger nodes in
batches and drops the index.

### Properties: transcode, don't parse

Node properties cannot be passed through untouched, and it is worth being precise about
why, because it determines how the hot loop is written.

**Bolt is a binary protocol and Cypher has no native JSON reader.** For `SET n = row.props`
to work, the client must emit PackStream: a map marker, then every key as a PackStream
string and every value as a typed `Long`/`Double`/`Bool`/`String`/`List`. Nothing in the
protocol forwards raw JSON text for the server to interpret. A JSON→PackStream transcode
is therefore unavoidable on the Bolt path.

What *is* avoidable is the expensive form of it. The naive implementation builds a
`serde_json::Value` per row — a hash map, boxed strings, an allocation per value — then
walks that tree to emit PackStream. The DOM is pure waste. Instead, **scan the JSON once
and emit PackStream bytes directly**, streaming, with no intermediate tree and
near-zero allocation (`sonic-rs`'s lazy API, or a hand-rolled scanner over the
`properties` sub-slice). Expect roughly an order of magnitude; measured in M0.

The line has to be touched regardless, since `nodeKey`, `label` and `additionalLabels`
sit in the same object and must be extracted anyway. Locating the `properties` value is
then a brace-matching scan over a slice the parser is already positioned on.

Two alternatives genuinely avoid the transcode, and both are rejected:

- **HTTP Query API instead of Bolt.** Parameters are plain JSON, so the `properties`
  substring could be copied into the request body verbatim — true passthrough. But it
  forfeits Bolt's compact encoding and connection multiplexing and inflates payloads;
  unlikely to net out ahead for bulk load. (It remains the fallback if the M0 driver gate
  fails, for unrelated reasons.)
- **Send properties as a string and parse server-side** with APOC's
  `apoc.convert.fromJsonMap`. Client cost collapses to a substring copy, but the work
  moves onto the server — the scarcer resource during a bulk load — and it adds an APOC
  dependency that is not guaranteed present.

### Declared schemas and sparse properties

Each label declares its property schema in the model file (§2). That resolves the two
conversions a passthrough would have deferred to the server:

- **Numeric typing.** JSON numbers are untyped; Neo4j distinguishes `Long` from `Double`.
  Declaring the type removes the ambiguity, and removes the failure mode where a property
  that is integral throughout the sample turns fractional later and silently changes type
  mid-load.
- **Temporal types.** JSON cannot express a date or datetime. A property intended as a
  Neo4j temporal must be declared and converted during transcode — relevant for the
  `Day`/`Event` labels in Model 3.

It also makes the transcoder materially faster: a fixed, known key set means key matching
becomes a lookup against a small perfect-hash table built once per label, instead of
general string comparison against an unknown map, and the value decoder for each key is
selected ahead of time rather than branching on whatever the JSON happens to contain.

**A declared schema is a closed set of permitted keys, not a required set.** Properties
are optional per row, and absent properties are never materialised anywhere in the
pipeline:

- **Neo4j store** — the emitted PackStream map contains only the keys actually present in
  that row. Absent means absent; nothing is written. (Even in the columnar encoding below,
  where a null is transmitted, Cypher's `SET n.k = null` does not create a property.)
- **Parquet intermediate** — an optional property is a nullable column. Parquet encodes
  nulls in definition levels, about a bit per value and RLE-compressed, with zero bytes in
  the data page. Sparse columns are effectively free.

JSON `null` and an absent key are treated identically — both mean "property not set" —
because that is also what Cypher does, and preserving a distinction Neo4j cannot represent
would be pointless.

**Wire encoding.** A declared schema unlocks a columnar payload, which is the node-phase
analogue of the property-less relationship fast path in §6. Instead of a list of maps —
which repeats every key name on every row — send one array per declared property:

```cypher
UNWIND range(0, size($_n) - 1) AS i
CREATE (n:Patient)
SET n.mrn       = $mrn[i],
    n.birthDate = $birthDate[i],
    n.deceased  = $deceased[i],
    n.riskScore = $riskScore[i]
```

Nulls in the arrays are absent properties and set nothing. Key names cross the wire once
per batch rather than once per row, which at 10⁹ nodes is a large saving, and PackStream
encodes homogeneous arrays compactly.

Two caveats, both for M0 to settle: per-property `SET` may cost more server-side than a
single bulk `SET n = $map`, which would offset the wire saving; and the statement grows
with the property count, so labels beyond roughly 30 properties should fall back to
list-of-maps. **List-of-maps carrying only present keys is the safe default**; the
columnar encoding ships only if measurement supports it.

The same reasoning applies to relationship properties, except that for relationships the
transcode already happens once in Phase 3 and the result is stored as typed Parquet
columns (§6), so Phase 4 emits PackStream straight from typed memory and never sees JSON.

### Resilience: batch failure and server failure want opposite policies

A controlled load may run for hours, so a server restart partway through is an ordinary
event rather than an exceptional one. Conflating it with a batch failure gets the policy
wrong in both directions, so the two are classified separately:

| Class | Examples | Policy |
|---|---|---|
| **Batch failure** | deadlock, lock timeout | Bounded: `max_retries` attempts with exponential backoff. The loader's own doing, and retrying forever would hide a real problem. |
| **Server unavailable** | connection refused/reset, server restarting, network partition | Wait and probe for up to `unavailable_window` (default 30 min), polling every `probe_interval`. **Does not consume the batch's retry budget** — nothing about the batch is wrong. |
| **Terminal** | syntax error, constraint violation, auth failure | No retry. |

Two details that only showed up in testing:

- **The driver connects lazily.** `Graph::connect` builds a pool and returns `Ok`
  without touching the network, so a successful connect proves nothing. The wait loop
  probes liveness before declaring success, or the first real query lands outside the
  loop and defeats the whole mechanism.
- **Connection-time waiting matters most on resume.** After a crash the operator
  restarts the loader, often while Neo4j is still coming back up. Failing instantly
  there turns a recoverable situation into a human retry loop.

**Verified:** a 100-second outage mid-load — longer than the driver's own internal retry
budget — was waited out and the run completed with all 237,943 nodes loaded, no operator
intervention and no failed run.

If the window does expire, the run fails cleanly and is resumable: the ledger protocol
above makes re-running the same command safe.

### M0 validation gates

> **Measured 2026-12-29 against Neo4j 2026.09.0 Enterprise — all gates pass.**
> See [`rust/README.md`](rust/README.md) for the run and `dlt doctor` for the harness.
> Notable: **`id()` is still available** (deprecated, not removed), so the i64 sizing
> assumption in §5 holds — ~8 GB rather than ~40 GB for the id column at 10⁹ nodes.
> `collect()` does preserve `UNWIND` order, so the ledger can store ids only and
> `ledger_store_keys` can stay off by default. Ledger atomicity confirmed: a
> deliberately failed batch leaves neither data nor ledger node.

Three assumptions here must be measured before the design is locked, not assumed:

1. **`collect()` preserves `UNWIND` row order.** True in practice; if the spike cannot
   demonstrate it robustly, flip `ledger_store_keys` to default-on.
2. **`id()` vs `elementId()`.** `id()` is deprecated in Neo4j 5. Confirm which is
   available on the target version and that `MATCH (n) WHERE elementId(n) = $x` produces a
   **seek**, not `AllNodesScan` — check with `EXPLAIN`. If only `elementId` is viable,
   store the numeric suffix as `i64` plus the per-database prefix once, and reconstruct
   the string at load time; storing 40-byte element-id strings for 10⁹ nodes is not
   acceptable.
3. **Ledger transaction overhead** as a percentage of batch time.
4. **Direct JSON→PackStream transcode vs. DOM-then-serialize**, measured in rows/sec/core
   on real node files. This decides whether the node phase is client-CPU-bound or
   server-bound, and therefore how `parse_threads` and `node_workers` are sized relative
   to each other.
5. **Columnar wire encoding vs. list-of-maps** — per-property `SET n.k = $k[i]` against a
   single `SET n = $map`, compared on wire bytes *and* server time, with sparse (mostly
   null) columns. Determines whether the columnar path in *Declared schemas* ships.

---

## 5. Phase 3 — Persistence layer

### Recommendation: SQLite *and* DuckDB, split by role

The brief asks which of SQLite or DuckDB is optimal. The honest answer is that there are
two different workloads here and they want opposite engines.

| Workload | Volume | Shape | Best fit |
|---|---|---|---|
| Batch state machine | ~10⁵ rows | frequent small `UPDATE`s, point reads, must be crash-durable | **SQLite** |
| key→id map writes | ~10⁹ rows | append-only, bulk | **DuckDB** |
| Relationship resolution | 2 × ~5×10⁹ lookups | bulk equi-join | **DuckDB** |

- **SQLite loses the join badly.** Resolution is not 10⁹ point lookups — framed that way
  it is hopeless on any B-tree. It is one large equi-join, and SQLite's nested-loop +
  index join is an order of magnitude or more off a vectorized hash join at this scale.
- **DuckDB loses the state machine.** It is columnar with optimistic MVCC and is poor at
  high-frequency small-transaction `UPDATE`s — exactly the batch state pattern.

So: **`control.sqlite` for the control plane, `data.duckdb` for the data plane.** Two
files, no overlap in responsibility. DuckDB additionally reads JSONL natively and writes
Parquet natively, which removes a large amount of Rust glue from Phase 3.

### Schema

```sql
-- data.duckdb
CREATE TABLE id_map (
  node_key VARCHAR NOT NULL,   -- globally unique (confirmed)
  node_id  BIGINT  NOT NULL,
  label_id USMALLINT NOT NULL, -- for stats/verification only; not needed for the join
  run_id   USMALLINT NOT NULL  -- which run created it — load-bearing for Day 1 (§9)
);
```

`node_key` is stored in full at the `small` and `medium` tiers; DuckDB's dictionary/FSST
string compression handles repetitive key formats well. `key_mode = "hash128"` substitutes
an `xxh3_128` hash (24 bytes/row total) at the cost of debuggability and a
collision-detection pass.

### Scale tiers

Both the map and the join sit behind an **`IdResolver` trait**, and the `[scale]` config
block selects the implementation. This is the single most important configuration
decision in the tool, because it is the one thing that cannot be fixed by tuning knobs
later — it changes which code path runs.

| Tier | Volume | `IdResolver` | `key_mode` | Join strategy |
|---|---|---|---|---|
| `small` | ≤100M nodes / 500M rels | DuckDB, map resident in memory | `full` | single in-memory hash join |
| `medium` | ~1B / ~5B | DuckDB, out-of-core | `full` | partitioned hash join, spills to `spill_dir` |
| `large` | 10B+ | sharded external hash join | `hash128` | shard-by-shard, bounded memory |

The `large` implementation is pure Rust: shard `(key, id)` by `xxh3(key) % N` into
append-only files during Phase 2, shard relationship rows identically, then join
shard-by-shard with an in-memory `hashbrown` map. Memory is bounded by shard size rather
than dataset size, and the shards parallelise across processes and hosts. It is
meaningfully more work to build than the DuckDB path and should only be implemented when a
real workload needs it — but the trait boundary goes in from M3 so adding it later is not
a rewrite.

**`tier = "auto"`** resolves from `est_nodes`/`est_rels` against `memory_budget` when
given. Since `dlt scan` already counts rows per file for verification, the resolved tier
is re-checked against the **actual** counts before Phase 2 begins: if the observed volume
crosses a tier boundary, the run stops with the measured numbers and the recommended
setting rather than silently proceeding on a path that will thrash or spill for hours. An
explicit `tier` is honoured as-is, with a warning on mismatch.

Tiers are **presets, not modes**. Every knob they set — `key_mode`, batch sizes,
concurrency, partition counts — remains individually overridable, and the resolved values
are written into the run record so a completed load is reproducible without re-deriving
them.

---

## 6. Phase 3 — Relationship resolution

One DuckDB statement per relationship type, reading JSONL directly and emitting
partitioned Parquet:

```sql
COPY (
  SELECT s.node_id                          AS start_id,
         e.node_id                          AS end_id,
         r.properties                       AS props,
         hash(s.node_id) % $partitions      AS part     -- partition expr from strategy.toml
  FROM   read_json_auto('data/has_summary/*.jsonl.zst') r
  JOIN   id_map s ON r.startNode = s.node_key
  JOIN   id_map e ON r.endNode   = e.node_key
  ORDER  BY part, least(start_id, end_id), greatest(start_id, end_id)
) TO 'state/resolved/HAS_SUMMARY'
  (FORMAT PARQUET, PARTITION_BY (part), COMPRESSION ZSTD);
```

Three deliberate choices:

- **Parquet, not JSONL, for the intermediate.** Typed, columnar, compressed, splittable,
  and — the real win — **all JSON parsing happens exactly once, here.** The Phase 4 loader
  reads typed columns and never touches a JSON parser on the hot path. See *Property
  handling* below.
- **`ORDER BY` inside the partition** establishes a consistent global lock-acquisition
  order (lower node id first) across every worker, which is the cheapest available
  deadlock mitigation, and gives sequential store/page-cache locality as a free bonus.
- **Partition column computed here**, so Phase 4 is a trivial file→worker mapping.

Dangling references are caught with a `LEFT JOIN` variant that routes unmatched rows to a
`_rejects` Parquet sink; `on_dangling_rel` decides whether that is a warning or fatal.

### Property handling

Relationship properties are rare, and a type that has them has the same ones on every row
(confirmed). That makes this much simpler than the general case, and it unlocks the
single biggest throughput win available in Phase 4.

A relationship type is classified into one of three shapes — from its declared
`properties` block where present, otherwise inferred from a sample (head + random) and
recorded in `strategy.toml`. As with nodes, a declared schema permits keys rather than
requiring them, and absent properties become nulls that cost essentially nothing in
Parquet and set nothing in Neo4j (§4, *Declared schemas and sparse properties*).

| Shape | Resolved Parquet | Cypher | Bolt payload |
|---|---|---|---|
| **`none`** — no properties | `start_id`, `end_id` only | `CREATE (a)-[:T]->(b)` | two parallel `i64` arrays |
| **`uniform`** — declared schema, keys optional per row | `start_id`, `end_id`, one nullable typed column per property | `CREATE (a)-[:T]->(b) SET r = row.props` | list of maps (present keys only), or columnar per §4 |
| **`mixed`** — undeclared / drifting | `start_id`, `end_id`, `props` JSON string | same, transcoded client-side | list of maps |

**The `none` case deserves its own path, not a `uniform` with zero columns.** A
property-less relationship row is 16 bytes of payload. Sent as two parallel long arrays,
PackStream encodes it near-optimally; sent as a list of maps it repeats the key names on
every single row, which at 5B relationships is a large amount of wire traffic and
server-side parsing for no information. The statement becomes:

```cypher
UNWIND range(0, size($s) - 1) AS i
MATCH (a) WHERE elementId(a) = $s[i]
MATCH (b) WHERE elementId(b) = $e[i]
CREATE (a)-[:HAS_CONTEXT]->(b)
```

Because bytes-per-row collapses, `none`-shaped types also support **much larger batches** —
the planner raises `rel_batch_rows` for them (order 50k vs 5k) under the same
`max_batch_bytes` ceiling. Given that properties are rare, most types in a real load will
take this path, so it is worth building properly rather than treating as a special case.

Two supporting details:

- `mixed` should be an alarm, not a silent fallback. If inference finds a type with
  drifting keys, it is reported at plan time — given the stated data shape it most likely
  indicates an upstream ETL problem.
- A row encountered at load time with keys outside its inferred schema is routed to
  `_rejects` under the same policy as a dangling reference. The schema can optionally be
  declared explicitly per type in the model file to skip inference entirely and make drift
  a hard error.

---

## 7. Phase 4 — Contention-aware relationship loading

This is the core of the tool. Creating a relationship locks both endpoint nodes, so unlike
node loading, relationship loading has genuine concurrency hazards. The planner works in
five layers, each falling back to the next when it cannot prove safety.

### Layer 1 — Type-level conflict graph (from the model)

Build a graph over relationship types with an edge between `T1` and `T2` when their
endpoint label sets intersect. Greedy-colour it; each colour class is a **wave**. Waves run
in sequence, types within a wave in parallel. This is the brief's own example — `relType1`
on `(label1,label2)` and `relType2` on `(label3,label4)` are disjoint, so they get the same
colour and run together.

Cheap, safe, and far too conservative: two types sharing label `Encounter` may well touch
entirely disjoint encounters.

### Layer 2 — Node-level overlap (from the data)

After resolution, the exact set of node ids touched by each type is known. Store it as a
`RoaringTreemap` (ids are dense `i64`s from a fresh database, so this compresses extremely
well) and test real intersection instead of label intersection. `T1 ⊥ T2` iff
`touched(T1) ∩ touched(T2) = ∅`. This turns the conservative colouring into an exact one
and typically merges several waves.

### Layer 3 — Intra-type partitioning

For one hot type, compute degree histograms from the resolved Parquet
(`GROUP BY start_id`, `GROUP BY end_id`), then apply a decision procedure:

0. **If an `ownerKey` is available, group by it and stop.** This is the preferred path,
   not an optimisation of the others.

   **Transaction boundary = owner boundary:** write each owning entity's subgraph inside a
   single transaction, bin-packing whole owners up to `max_batch_bytes`. A transaction
   then touches only nodes belonging to its own owners, no two transactions share an
   owner, and **zero contention holds by construction rather than by discovery** — there
   is nothing to verify afterwards. Packing by owner also keeps a chain's records
   allocated together instead of interleaved with other owners' writes, which helps store
   locality.

   Constraint: never split one owner across *concurrently running* transactions. Splitting
   within a partition is fine, since a partition is processed sequentially by one worker —
   which is also how an oversized owner (millions of events) is handled.

   This applies to any type whose endpoints are both owned by the same root: the whole
   patient spine in Model 2, and all six day/event chain types in Model 3.

1. **Otherwise, union-find over the type's own edge list** to *recover* ownership that was
   not declared. O(n·α), parallelisable. Many small components → partition by component
   (greedy bin-pack into `partitions` buckets), same zero-contention result reached the
   expensive way. Catches chain and spine patterns with no model file needed: `NEXT` over
   encounters yields one component per patient.

   Union-find exists only because ownership may not be written down. When it is, step 0
   is strictly better — and in the Spark deployment (`spark/PLAN.md` §5) this step is not
   viable at all, since distributed connected components is iterative with round count
   scaling in chain diameter.

2. **If one component dominates** (> ~20% of rows), the type is hub-shaped and neither
   step 0 nor union-find helps — the endpoints are not privately owned. Pick the
   **lower-cardinality side** — the dimension — and partition by
   `hash(hot_id) % P`. Every relationship into a given dimension node lands on one worker,
   so the supernode is never contended. The cold side (low degree, e.g. an encounter with
   five diagnoses) may collide across workers, but briefly, and the sorted lock ordering
   from Section 6 plus deadlock retry covers it.

   Partitioning the *other* way — by the cold side — is the tempting mistake: it protects
   low-degree nodes that were never the problem and smears every supernode across all
   workers.

3. **Supernode lanes.** Nodes above a degree threshold (default: top 0.01% or >1M degree)
   are pulled into a dedicated serialized stream with large batches, loaded ahead of the
   parallel remainder. A 10M-degree node serializes no matter what; giving it its own lane
   stops it from poisoning every other worker's throughput.

### Layer 4 — Deadlock avoidance invariant

Every batch is sorted by `(least(s,e), greatest(s,e))` (done in Phase 3). Monotone,
consistent ordering across all workers. Residual
`Neo.TransientError.Transaction.DeadlockDetected` is retried with exponential backoff —
safe because a batch is a single atomic transaction, so a deadlocked batch rolled back
cleanly and its ledger node does not exist.

### Layer 5 — Runtime adaptation (AIMD)

Static plans are wrong sometimes. Each wave tracks deadlock rate, lock-wait time, p99
batch latency, and worker skew. An additive-increase/multiplicative-decrease controller
raises concurrency while the wave is clean and halves it on sustained contention. This is
what makes a mediocre static plan recover instead of thrash, and it is the single highest
value-per-line feature in the scheduler.

### Worked examples — the three models from the brief

**Model 1 — Customer → Summary → ProductGroup, summary unique per (customer, productGroup).**

Each summary node is touched exactly once by each type, so the summary side is never the
hazard; Customer and ProductGroup are. The planner picks hot-side partitioning per type:
`HAS_SUMMARY` by `hash(customer_id)`, `FOR_PRODUCT_GROUP` by `hash(productGroup_id)`.
That matches the brief's instinct ("one thread per product group, load in sequence") and
generalises it to the other type. The two types overlap on Summary at node level, so
Layer 2 puts them in separate waves by default; co-scheduling them is a measured opt-in,
since each summary is touched only once per type and collisions are rare.

**Model 2 — Patient journey.**

Two distinct sub-problems, and conflating them is why this model is hard:

- *Spine* (`FIRST_ENCOUNTER`, `LAST_ENCOUNTER`, `NEXT`, yearly markers): every one of
  these is confined to a single patient's encounter set. Union-find over `NEXT` yields one
  component per patient. All four types share the same partition key and disjoint
  components, so they are **co-scheduled in one wave partitioned by patient, with provably
  zero contention** — the best case the tool can produce.
- *Dimensions* (`HAS_DIAGNOSIS`, `HAS_PRESCRIPTION`, `HAS_PROVIDER`): different dimension
  labels, so mutually non-conflicting and run in parallel. Each is internally partitioned
  by `hash(dimension_id)` with supernode lanes for the top diagnoses and drugs. All three
  touch Encounter, but at low degree — handled by lock ordering and retry.

Running the spine wave first also warms the encounter pages for the dimension wave.

**Model 3 — Customer → Day chain → Event chain → Context.**

Structurally Model 2 with two nested spines. **`Day` nodes are per-customer, not a shared
global calendar** (confirmed), which makes this the best case the tool can produce: the
entire subtree beneath a customer is private to that customer.

Union-find over the day chain yields one component per customer, and the event chains
nest inside those same components. So `FIRST`, `LAST`, `NEXT`(Day), `FIRST_EVENT`,
`LAST_EVENT` and `NEXT`(event) all share one partition key and disjoint components —
**a single wave partitioned by customer, provably zero contention, six relationship types
co-scheduled.** No supernode lanes, no deadlock retries, no waves to sequence. Throughput
is bounded only by client CPU and server write rate.

`HAS_CONTEXT` is the one type that falls outside this: **`context` nodes are shared across
customers** (confirmed), so it is an ordinary `hub-dimension` type — partition by
`hash(context_id)` with supernode lanes for the hottest contexts. It also cannot be
co-scheduled with the customer wave, because every `Event` appears in both and Layer 2's
node-level overlap test is therefore total.

So Model 3 resolves to exactly **two waves**:

| Wave | Types | Partition | Contention |
|---|---|---|---|
| 1 | `FIRST`, `LAST`, `NEXT`(Day), `FIRST_EVENT`, `LAST_EVENT`, `NEXT`(event) | customer (component) | none, provably |
| 2 | `HAS_CONTEXT` | `hash(context_id)` + supernode lanes | brief event-side collisions, handled by lock ordering + retry |

Wave 1 runs first: it is the contention-free one, and it warms the event pages that
wave 2 then reads.

Declaring `Day.owner = {type: "FIRST", from: "Customer"}` and
`Event.owner = {type: "FIRST_EVENT", from: "Day"}` in the model file lets the planner reach
this conclusion before profiling rather than deriving it from component-size
distributions afterwards.

**Scale note:** per-customer days means `Day` is not a small calendar dimension — it is
customers × active days, likely the largest node label in the dataset, with `Event` larger
still. These two labels will dominate Phase 2 wall-clock and `id_map` size, so they should
lead the node queue (they unblock the most relationship work) and they are the labels to
size the Section 5 capacity estimate against.

### The generalisation

Across all three models the same concept does the work: **the ownership root**. Classify
every relationship type by it:

| Class | Strategy |
|---|---|
| **Owned** — both endpoints under the same root | Group by owner, one transaction per owner-group, co-schedule all owned types in one wave. Zero contention by construction. |
| **Shared-facing** — one endpoint is a dimension | Separate wave, partition by the dimension side, supernode lanes. |

The `owner` field declares the root; union-find recovers it when undeclared; an
`ownerKey` column on the input rows makes it free. Shared-facing types are the only place
genuine contention lives, and isolating them into their own wave is cheap — one extra
wave in the sequence. That is where contention-management effort belongs, because it is
the only place it is needed.

---

## 8. The agent — recommendation and plan

The brief asks whether an agent should handle the data-model reasoning. **Recommendation:
yes, but strictly offline — never in the load loop.**

Three reasons the loader itself must stay deterministic:

1. Requirement 6 (exactly-once under retry) is a correctness argument that depends on
   reproducible batch identity. A nondeterministic component in that path invalidates it.
2. Per-batch decisions have a millisecond budget; an LLM call is seconds.
3. At 10⁹ rows the cost is absurd, and the decisions actually needed at runtime — retry,
   backoff, rebalance — are exactly what the Section 7 control loop already does well.

What an LLM *is* genuinely better at here is **reading a schema and recognising what it
is**: that `FIRST_ENCOUNTER`/`LAST_ENCOUNTER`/`NEXT` is a linked-list idiom with a head and
tail pointer, or that `Day` with `FIRST`/`LAST`/`NEXT` is a calendar spine. That is
pattern recognition over a small input, done once, where a human can review the output.
So the split is: **LLM interprets the model; Rust executes the plan.**

### Three components

**A. Model Advisor — `dlt advise`**

- Input: the data model file plus a `profile.json` emitted by a cheap `dlt profile` pass
  (label cardinalities, degree histograms per type and side, component-size distributions,
  label co-occurrence, top-K supernodes).
- Output: a `strategy.toml` — per-type `partition_by`, wave assignment, partition count,
  batch size, supernode thresholds, and a one-line `reason` for each decision.
- Emitted through a **structured output schema**, so the result is machine-validated, not
  parsed out of prose.

**The guardrail is the important part.** The advisor's output is advice, not authority.
The Rust planner validates every suggestion against the measured statistics and overrides
anything unsafe — a `partition_by` that leaves a known supernode spread across workers is
rejected and replaced with the Layer-3 default. With no strategy file at all, the planner
runs Section 7 unaided. The agent can only ever improve on a working baseline, never
break it.

**B. Post-run Diagnostician — `dlt explain-run`**

Takes the run's metrics (per-wave throughput, deadlock counts, lock-wait time, batch
latency percentiles, worker skew) and produces ranked recommendations plus a concrete diff
to `strategy.toml`. This closes the loop: run → measure → revise → re-run. It is also the
cheapest component to build and probably the most immediately useful.

**C. Pattern catalog — `dlt patterns`**

This is the answer to "an agent that learns the data models." Rather than opaque learned
weights, maintain a **checked-in catalog of named patterns**, each with a matcher (a
predicate over model shape + statistics) and a strategy template:

| Pattern | Shape | Strategy |
|---|---|---|
| `spine-chain` | `(A)-[:FIRST]->(B)`, `(B)-[:NEXT]->(B)`, `(A)-[:LAST]->(B)` | partition by root `A`, co-schedule all spine types |
| `hub-dimension` | `(A)-[:R]->(D)`, `D` low cardinality / high degree | partition by `D`, supernode lanes |
| `unique-pair-bridge` | `(A)-[:R1]->(B)-[:R2]->(C)`, `B` unique per `(A,C)` | hot-side partition per type, separate waves |
| `calendar-chain` | nested `spine-chain` | partition by outermost root |

The LLM's job on a new model is to map it onto existing catalog entries or propose a new
entry, which a human reviews and promotes. The system genuinely accumulates knowledge, and
— unlike a learned model — every entry is **auditable and testable**: each pattern ships
with a regression test over synthetic data asserting its contention properties.

### Implementation path

Start the advisor as an **out-of-band tool** — a Claude Code skill or CLI subprocess that
reads `profile.json` and writes `strategy.toml`. Zero API-key management inside the
loader, zero new runtime dependencies, and it can be iterated on without touching Rust.

Promote it to an embedded client (`reqwest` + a thin Claude API wrapper; there is no
official Anthropic Rust SDK) only if it needs to run unattended in CI. Confirm current
model IDs and pricing before implementing that step rather than hard-coding them now.

---

## 9. Day-1 / incremental loading

> **Implemented and tested.** See `rust/README.md`. One thing below changed in the
> building: Day-1 is **not** layered on Day-0. Arbitrary changes may have intervened, and
> because element ids are reused after deletion an inherited id map can point at the
> wrong node. `sync-ids` therefore discards and rebuilds, and a Day-1 load refuses to
> start without it.

The Day-0 design already carries most of what Day 1 needs; these are the specific hooks.

**Prerequisite: an index on the *real* primary key.** Standard bulk-load shape — load
without indexes, build them once at the end. Two corrections to the obvious reading:

- The index goes on the **application's primary key inside `properties`**, not on the
  `nodeKey` surrogate, which is never written to the graph (Section 0). Each `[[nodes]]`
  source names it via `pk_field`.
- **Some of these indexes may already exist** before Day 0 ever runs, for labels the
  application already queries. `dlt doctor` and the node phase both report what is
  present, so the post-load step creates only what is missing.

1. **Existing key→id mapping** — `dlt sync-ids` repopulates `id_map` from the database via
   the primary-key index. Because `id_map` is durable across runs, the common case needs
   no sync at all.

   **The per-label index policy makes this far smaller than it first appears.** Lookups
   are only possible, and only *needed*, for indexed context labels — roughly 1% of
   nodes. Temporal nodes are never looked up: they have no index, and they do not need
   one, because a new encounter is by definition new. It is created and attached by
   traversing from its context node's `LAST_` pointer. This is exactly the brief's
   original rule — if either endpoint is new, skip the lookup and go straight to the
   create list.

   So the surrogate/real-key join is required only for the indexed minority. Two ways to
   supply it, and the choice is the ETL's:

   - **Make the surrogate deterministic across runs** (derive it from the real key). The
     persisted `id_map` then resolves Day-1 surrogates directly and no join is needed.
     Cheaper, and the one to prefer.
   - **Carry the real key on relationship-endpoint rows** for the indexed labels.

2. **New-vs-existing classification comes free.** `id_map.run_id` records which run created
   each node. At resolution time each relationship row is classified as `old_old`,
   `new_old`, or `new_new` with a single additional join predicate — no extra pass.

3. **Cardinality-driven routing** (the brief's point 3) becomes a `CASE` in the resolution
   SQL:
   - `cardinality = unique_pair` **and** `old_old` → the relationship may already exist →
     route to a lookup/`MATCH`-and-`SET`-properties stream.
   - **Any endpoint new** → the relationship cannot exist → route straight to the `CREATE`
     stream, no lookup. This is the brief's key optimisation and it falls out of the
     `run_id` column for free.
   - `cardinality = multi` → always `CREATE`.

4. The three streams (`create`, `match_and_set`, `skip`) are separate Parquet outputs and
   go through the same wave/partition scheduler. The `match_and_set` stream uses
   `MATCH (a)-[r:T]->(b) WHERE elementId(a)=… AND elementId(b)=…`, which is a seek on both
   sides plus a short relationship-chain walk — no index needed.

5. **Model-specific hints** (the brief's point 5) are the pattern catalog from Section 8
   applied to incremental loads — e.g. appending to an encounter chain means locating the
   current tail via `LAST_ENCOUNTER`, rewriting one pointer, and appending, rather than
   scanning. These become catalog entries with an `incremental` strategy alongside the
   bulk one.

---

## 10. Verification, observability, operations

- **Verification**: per-label node counts and per-type relationship counts compared against
  the row counts recorded during the scan phase; ledger `ids` array length checked against
  expected batch size; dangling-reference reject counts reported.
- **Metrics** (Prometheus): rows/sec and bytes/sec per phase, in-flight transactions, batch
  latency histogram, deadlock and retry counters per type, worker skew, DuckDB spill
  volume, queue depths.
- **Progress**: `indicatif` multi-bar, one per wave, plus an ETA derived from measured
  throughput.
- **Logs**: `tracing` with a span per batch carrying `batch_id`, so a failure is traceable
  to an exact byte range in an exact file.
- **CLI surface**:
  `dlt scan` · `dlt infer-schema` · `dlt profile` · `dlt plan` · `dlt advise` ·
  `dlt load [--phase nodes|rels]` · `dlt resume` · `dlt verify` · `dlt finalize` ·
  `dlt explain-run`
### Server-side load runbook

Self-managed means these are available, and several of them matter more than anything in
the client. Documented as a reviewed runbook applied before the load and reverted after —
**not automated by `dlt`**, which should never silently rewrite a production server's
configuration. Setting names are Neo4j 5.x and must be checked against the target version
(they were renamed wholesale from 4.x).

| Setting | Why it matters here |
|---|---|
| `server.memory.pagecache.size` | The dominant factor. Relationship creation touches both endpoint node records; if the node store does not fit, every batch turns into random reads. Size it against the node + relationship store, not against RAM. |
| `db.tx_state.memory_allocation = OFF_HEAP` | Keeps large write transactions out of the Java heap and off the GC's back. |
| `dbms.memory.transaction.total.max` | A ceiling that prevents a mis-sized batch from destabilising the server. Pair with `max_batch_bytes` on the client. |
| `db.checkpoint.interval.time` / `.tx` | Relaxed during the load so checkpoint I/O does not contend with write throughput. The main thing the AIMD controller will otherwise react to as "contention". |
| `db.tx_log.rotation.retention_policy` | Bulk loading generates enormous transaction logs; without a retention policy this fills the disk mid-run. A real and easily-overlooked failure mode. |
| `server.bolt.thread_pool_max_size` | Must exceed `node_workers + rel_workers`, or client concurrency silently queues server-side and the AIMD controller misreads the latency as contention. |
| Create no *new* indexes until `dlt finalize` | Already the design. Note this is about indexes **this tool** creates — an application index that already exists on a label is left alone, reported at startup, and maintained by `CREATE` as it writes. |

**Loader placement.** Co-locating `dlt` with the server removes per-batch network RTT,
which is worth real throughput given thousands of small transactions. But the Parquet
intermediate and `spill_dir` do substantial disk I/O, so if co-located they must sit on a
**different device from the Neo4j store and transaction logs** — otherwise the resolution
phase starves the load phase and the win is lost. A separate host on a fast local network
is the simpler default.

### Metrics correlation

Because the server is ours, `explain-run` ingests server-side metrics alongside client
ones — page cache hit ratio and eviction rate, checkpoint duration and frequency,
transaction log rotation, and GC pauses. This matters because the three main causes of a
slow wave look identical from the client (batch latency rises) and are only
distinguishable server-side: page cache thrash, checkpoint stalls, and genuine lock
contention. Client-side metrics alone would send the AIMD controller and the
diagnostician after the wrong one.

---

## 11. Milestones

| # | Deliverable | Est. | Exit criterion |
|---|---|---|---|
| **M0** | **Spike** | 1 wk | **DONE** — `neo4rs` 0.8.1 validated against 2026.09 Enterprise; `collect()` ordering, `elementId` round-trip, ledger atomicity and disjoint-write concurrency all pass; ~238k nodes/s and ~125k rels/s on a laptop. DuckDB appender rate still unmeasured. |
| M1 | Config, model parsing, scan/chunk, node loader | 2 wk | 100M nodes loaded, no resume support |
| M2 | Exactly-once ledger, state machine, resume | 1.5 wk | Kill -9 mid-load → resume produces exactly the correct node count |
| M3 | `IdResolver` trait, DuckDB map + resolution engine + Parquet output, `small`/`medium` tiers | 2 wk | 1B-row relationship join completes out-of-core; tier auto-resolution validated against scan counts |
| M4 | Relationship loader (incl. property-shape classification and the `none` fast path), Layer 1–2 wave scheduling | 2 wk | End-to-end Day-0 load on a real dataset |
| M5 | Full planner: union-find, degree profiling, supernode lanes, AIMD | 2.5 wk | Measured speedup vs. M4 on Models 2 and 3 |
| M6 | Agent: `profile` → `advise` → `strategy.toml`, pattern catalog, `explain-run` | 2 wk | Advisor output beats the deterministic planner on ≥1 real model |
| M7 | Day-1 incremental | 3 wk | Incremental load correct against a Day-0 database |

M0 is a hard gate. Everything downstream assumes a Bolt driver that sustains the required
throughput and returns ids cheaply; if `neo4rs` cannot, the fallback decision needs to
happen in week one, not week six.

---

## 12. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| ~~`neo4rs` throughput or maturity insufficient~~ | ~~High~~ | **Retired** — M0 passed on 2026.09; 0.8.1 warns it lacks client-side routing, which matters only for clusters |
| ~~`collect()` ordering not guaranteed~~ | ~~High~~ | **Retired** — verified preserved; `ledger_store_keys` stays off |
| ~~`id()` removed~~ | ~~High~~ | **Retired** — still available in 2026.09; i64 sizing holds |
| Supernode serialization dominates wall-clock | Medium | Dedicated lanes; `explain-run` surfaces it explicitly |
| DuckDB join spills badly at 5B rows | Medium | Partition the join by key shard; `large` tier (sharded hash join) behind the same `IdResolver` trait |
| Declared tier wrong for the real data | Medium | `auto` resolution re-checked against actual scan counts; run halts with measured numbers before Phase 2 rather than thrashing |
| Server checkpoint pressure stalls the load | Medium | Checkpoint tuning in the §10 runbook; server metrics let `explain-run` distinguish this from lock contention, which looks identical client-side |
| Transaction logs fill the disk mid-run | Medium | Retention policy is an explicit runbook item; `dlt` pre-flight checks free space against estimated log volume before Phase 2 |
| Agent proposes an unsafe strategy | Low | Planner validates and overrides; strategy file is human-reviewed and version-controlled |

---

## 13. Open questions

1. **Which tiers must actually ship?** `medium` is the default and M3 builds it. `small`
   is nearly free on the same code path. `large` is a separate `IdResolver`
   implementation and roughly two extra weeks — worth building only if a real workload is
   headed past ~5B relationships. The trait boundary lands in M3 either way.
2. **Who authors the per-label property schemas, and is `dlt infer-schema` + hand-edit the
   right workflow?** Schemas are now required per label (§2, §4). Inference from a sample
   makes them cheap to bootstrap, but a sample cannot distinguish "rare" from "absent", so
   the generated block needs a human pass before it becomes authoritative — particularly
   for `required` flags and for temporal properties, which JSON cannot express and
   inference will therefore always guess wrong as `string`.
