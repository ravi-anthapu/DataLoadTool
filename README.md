# DataLoadTool (`dlt`)

Bulk-load large datasets into Neo4j using `CREATE`, without indexes during the load, with
exactly-once batch semantics and a contention-aware relationship scheduler driven by the
data model.

> **Status: Day-0 vertical slice implemented and working; the rest is specification.**
>
> [`rust/`](rust/) contains a working loader — scan, node load with exactly-once
> recovery, resolve, relationship load, verify, finalize — **validated against Neo4j
> 2026.09.0 Enterprise**, including a real `SIGKILL` crash-recovery test. All M0 gates
> pass. **Start with [`USAGE.md`](USAGE.md)** for how to run it;
> [`RUN-REPORT.md`](RUN-REPORT.md) has the full test evidence.
>
> Not yet built: the DuckDB id map, the Parquet intermediate, adaptive concurrency,
> supernode lanes, the LLM advisor, and Day-1 incremental. Commands below marked
> *(planned)* do not exist yet.

---

## Input formats

What ETL has to produce depends on the shape of the model: directly-connected entities
are flat rows, timelines are not. [`INPUT-FORMATS.md`](INPUT-FORMATS.md) specifies both,
with the reasoning for why a chain cannot be fed as relationship rows on an incremental
load.

## The problem

Loading a billion nodes and several billion relationships into Neo4j runs into three
things that do not show up at small scale:

1. **`CREATE` is not idempotent.** Any retry — a dropped socket, a timeout, a process
   restart — risks duplicating a batch. You cannot simply "run it again".
2. **Relationship creation locks both endpoint nodes.** Naive parallelism produces lock
   contention and deadlocks, and a single supernode can serialise an entire load.
3. **Without indexes, nothing can be looked up by key.** You need your own `nodeKey → nodeId`
   map, built during the node load and large enough that resolving relationships against
   it is a serious join rather than a lookup loop.

`dlt` addresses all three, and uses the data model to schedule relationship writes so that
concurrent transactions do not touch the same nodes.

---

## How it works

```
  ┌──────────┐  ┌──────────┐  ┌───────────┐  ┌───────────┐  ┌──────────┐  ┌──────────┐
  │ 0 Plan   │─▶│ 1 Scan   │─▶│ 2 Nodes   │─▶│ 3 Resolve │─▶│ 4 Rels   │─▶│ 5 Verify │
  │ config + │  │ chunk    │  │ CREATE    │  │ join via  │  │ CREATE   │  │ counts + │
  │ model +  │  │ files to │  │ + ledger  │  │ key→id →  │  │ by wave/ │  │ finalize │
  │ strategy │  │ offsets  │  │ → id map  │  │ Parquet   │  │ partition│  │ ledger   │
  └──────────┘  └──────────┘  └───────────┘  └───────────┘  └──────────┘  └──────────┘
```

Three ideas carry most of the weight:

**Exactly-once via an in-transaction ledger.** Each batch writes a `_DltBatch` marker
*inside the same transaction as the data*, so the marker existing is exactly equivalent to
"this batch committed" — an indeterminate failure is resolved with one lookup instead of a
guess. Batches are content-addressed byte ranges, so they are deterministically
re-readable.

The marker is deleted as soon as the batch is durably recorded locally, which keeps the
ledger proportional to in-flight work rather than to the whole run. Node markers carry
their generated ids (the key→id mapping has nowhere else to come from if a response is
lost); relationship markers do not, because the relationship phase only ever asks whether
a batch committed.

**Resolution is a join, not a lookup loop.** Turning `startNode`/`endNode` keys into node
ids for 5B relationships is one large equi-join. Treating it as a billion point lookups is
the main way this goes wrong.

**Contention is designed out, not retried away.** Relationship types are classified by
ownership: if both endpoints belong to the same root entity (a patient, a customer), group
by that owner and make the owner's subgraph one transaction — no two transactions share a
node, so contention is zero *by construction*. Only types facing shared dimension nodes
need partitioning, supernode lanes and retry.

---

## Two deployments

| | [Standalone](PLAN.md) | [Hybrid Spark](spark/PLAN.md) |
|---|---|---|
| Runtime | Single Rust process | Spark cluster + driver app |
| Scan / profile / resolve | Rust + DuckDB | **Spark** |
| Neo4j writes | Rust | **Plain Neo4j driver (not Spark)** |
| Scales past ~5B rels | Needs sharded hash join | Free — Spark shuffles |
| Adaptive concurrency | Yes | Yes (writer is single-process) |
| Operational footprint | One binary | Cluster + orchestration |

The hybrid exists because the two halves have opposite fits: resolution genuinely scales
horizontally, while Neo4j writes are bounded by one database and need precise control that
Spark's execution model cannot give. **Spark never connects to Neo4j; the writer never
does distributed computation.** Everything crosses as Parquet.

Pick standalone unless you already run Spark or expect to exceed ~5B relationships.

---

## Repository layout

```
.
├── README.md                  this file
├── pre_plan_context.md        original requirements brief
├── PLAN.md                    standalone Rust implementation plan
├── USAGE.md                   how to run it — all three deployments
├── DECISIONS.md               decision log — what was chosen and why
├── RUN-REPORT.md              implementation run: test evidence, findings, open items
├── examples/
│   └── customer-product-group/   1e9-row worked example: Aura + AWS runbooks
├── tools/                     csv -> jsonl converter for the example dataset
├── rust/                      WORKING IMPLEMENTATION — Day-0 vertical slice
│   ├── README.md              build notes, measured results, gaps
│   └── src/                   scan, nodes, resolve, rels, verify, doctor, datagen
└── spark/
    ├── README.md              build, deploy, use
    ├── DEPLOYMENT.md          managed clusters (Databricks, Synapse, EMR…)
    ├── PLAN.md                hybrid Spark + driver plan
    ├── DECISIONS.md           decision log for the Spark discussion
    ├── build.sh               → dist/dlt_spark.zip
    └── dlt_spark/             PySpark: scan, profile, resolve
```

---

## Input formats

### Node files — JSON Lines, one or more per label

```json
{"nodeKey":"P-00013","label":"Patient","additionalLabels":["Active"],"properties":{"mrn":"883120","birthDate":"1972-04-11","riskScore":0.42}}
{"nodeKey":"P-00014","label":"Patient","additionalLabels":[],"properties":{"mrn":"883121","birthDate":"1965-11-02"}}
```

Note the second row omits `riskScore`. **Properties are optional per row.** Absent
properties are never materialised — not in the Parquet intermediate, not in Neo4j.

### Relationship files — JSON Lines, one or more per type

```json
{"startNode":"P-00013","endNode":"E-91002","type":"FIRST_ENCOUNTER","properties":{}}
{"startNode":"E-91002","endNode":"E-91003","type":"NEXT","properties":{}}
{"startNode":"E-91002","endNode":"D-I10","type":"HAS_DIAGNOSIS","properties":{"primary":true}}
```

### Requirements

- **`nodeKey` must be globally unique across all labels.** This makes resolution a plain
  two-sided join. Relationship rows carry no labels, so per-label uniqueness would be
  ambiguous.
- **Emit an `ownerKey` on node rows** where the label belongs to a root entity — each
  `Encounter` carries its `Patient` key, each `Event` its `Customer` key. This is what
  makes zero-contention scheduling possible without an expensive graph analysis. See
  [input asks](spark/PLAN.md#6-input-options-that-make-this-harder--requested-feedback).
- **Mark which labels need an index.** In `model.json`, a label with an `owner` is
  treated as *temporal* (encounter, transaction, event) and is not indexed — such nodes
  are reached by traversing from their context node, never looked up directly. Measured:
  1B nodes load in 30 min unindexed vs 8 hours with two indexes present, and temporal
  nodes typically outnumber context nodes ~100:1. `dlt finalize --create-indexes` builds
  only the ones that are wanted.
- **For Spark: avoid single large `.gz` files.** gzip is not splittable, so one 100 GB
  file reads on one core regardless of cluster size. Emit many files of ~128 MB–1 GB, or
  Parquet.

---

## Configuration

Three files, separated by who owns them.

### `model.json` — the data model

Describes labels, relationships, ownership, and property schemas.

```jsonc
{
  "nodes": [
    { "label": "Patient",
      "properties": {
        "mrn":       { "type": "string", "required": true },
        "birthDate": { "type": "date" },
        "riskScore": { "type": "double" }
      }
    },
    { "label": "Encounter",
      "owner": { "type": "FIRST_ENCOUNTER", "from": "Patient" },
      "properties": { "admittedAt": { "type": "datetime" } }
    },
    { "label": "Diagnosis", "dimension": true }
  ],

  "relationships": [
    { "type": "FIRST_ENCOUNTER", "startLabel": "Patient",   "endLabel": "Encounter",
      "shape": "chain" },
    { "type": "NEXT",            "startLabel": "Encounter", "endLabel": "Encounter",
      "shape": "chain",        "cardinality": "unique_pair" },
    { "type": "HAS_DIAGNOSIS",   "startLabel": "Encounter", "endLabel": "Diagnosis",
      "shape": "hub_dimension", "hotSide": "end",
      "properties": { "primary": { "type": "boolean" } } }
  ]
}
```

Key points:

- **`properties` declares *permitted* keys, not required ones.** Everything is optional
  per row unless marked `"required": true`.
- **Types are Neo4j types, not JSON types.** This is how `long` vs `double` gets resolved
  (JSON numbers are untyped) and how `date`/`datetime` work at all (JSON cannot express
  them).
- **`owner`** declares which relationship attaches a label to its root entity. This drives
  the zero-contention scheduling.
- **`dimension: true`** marks a shared lookup label whose nodes are expected supernodes.

Bootstrap this file with `dlt infer-schema`, then hand-edit — inference cannot distinguish
"rare" from "absent" and will always guess temporal properties wrong as `string`.

### `dlt.toml` — what to load

```toml
[run]
name = "day0-prod"

[neo4j]
uri             = "neo4j://neo4j-prod:7687"
database        = "neo4j"
auth_env        = "NEO4J_AUTH"       # credentials via env, never inline
max_connections = 64
tx_timeout      = "120s"

[concurrency]
node_workers  = 32                   # in-flight node transactions
rel_workers   = 16                   # in-flight relationship transactions
parse_threads = 16

[batching]
node_batch_rows = 10_000
rel_batch_rows  = 5_000              # raised automatically for property-less types
max_batch_bytes = "8MiB"
adaptive        = true               # AIMD controller reacts to deadlock rate

[scale]
tier          = "auto"               # auto | small | medium | large
est_nodes     = 1_000_000_000
est_rels      = 5_000_000_000
memory_budget = "64GiB"
spill_dir     = "state/spill"

[storage]
control_db   = "state/control.sqlite"
data_db      = "state/data.duckdb"
resolved_dir = "state/resolved"

[safety]
ledger          = true               # required for exactly-once
on_dangling_rel = "reject"           # reject | skip | fail
on_schema_drift = "reject"           # reject | widen | fail
max_retries     = 5

[[nodes]]
label       = "Patient"
files       = ["data/patient/*.jsonl"]
key_field   = "nodeKey"
props_field = "properties"

[[nodes]]
label      = "Encounter"
files      = ["data/encounter/*.jsonl"]
owner_field = "ownerKey"             # enables owner-grouped scheduling

[[relationships]]
type  = "NEXT"
files = ["data/next/*.jsonl"]
```

### `strategy.toml` — how to load (generated, reviewed, committed)

Produced by `dlt plan` from measured statistics. Check it into version control so loads
are reproducible and strategy changes are diffable.

```toml
[[wave]]
id    = 1
types = ["FIRST_ENCOUNTER", "LAST_ENCOUNTER", "NEXT"]
  [wave.shared]
  partition_by = "owner"             # group by Patient; one transaction per owner-group
  partitions   = 64
  reason       = "all endpoints owned by Patient; zero contention by construction"

[[wave]]
id    = 2
types = ["HAS_DIAGNOSIS", "HAS_PRESCRIPTION", "HAS_PROVIDER"]
  [wave.HAS_DIAGNOSIS]
  partition_by   = "end"             # Diagnosis is the hot side
  partitions     = 32
  supernode_lane = true
  reason         = "p99 end-degree 1.2M; dimension-side partitioning avoids supernode contention"
```

---

## Usage

Full walkthroughs for all three deployments are in [`USAGE.md`](USAGE.md). Summary:

### Standalone

```bash
# 1. Bootstrap a property schema from a sample, then hand-edit it   (planned)
dlt infer-schema --config dlt.toml --sample 100000 --out model.json

# 2. Index the input files into deterministic, re-readable chunks
dlt scan --config dlt.toml

# 3. Measure degree distributions, cardinalities and supernodes    (planned)
dlt profile --config dlt.toml --out profile.json

# 4. Generate the load strategy from those statistics              (planned)
dlt plan --config dlt.toml --model model.json --profile profile.json --out strategy.toml

# 5. (Optional) LLM advisor refines the strategy                   (planned)
dlt advise --model model.json --profile profile.json --out strategy.toml

# 6. Load
dlt load --config dlt.toml --strategy strategy.toml

# 7. Reconcile counts, then drop the ledger and its index
dlt verify   --config dlt.toml
dlt finalize --config dlt.toml
```

### Resuming after a failure

Safe to run at any time. Committed batches are detected via the ledger and skipped;
in-flight and unknown batches are resolved against it, not guessed at.

```bash
dlt resume --config dlt.toml
```

### Diagnosing a slow run

```bash
dlt explain-run --run day0-prod
```

Correlates client metrics against server-side ones. This matters because page cache
thrash, checkpoint stalls and genuine lock contention are **indistinguishable from the
client** — all three just look like rising batch latency.

### Running phases separately

```bash
dlt load --config dlt.toml --phase nodes
dlt load --config dlt.toml --phase rels --wave 1
```

### Hybrid Spark

The pipeline alternates between engines; each step is independently restartable.

```bash
# Spark: JSONL → typed Parquet, plus statistics
spark-submit --class com.neo4j.dlt.Scan    dlt-spark.jar --config dlt.toml
spark-submit --class com.neo4j.dlt.Profile dlt-spark.jar --config dlt.toml

dlt plan --config dlt.toml --model model.json --profile profile.json --out strategy.toml

# Writer: nodes → emits the key→id map as Parquet
dlt load --config dlt.toml --phase nodes --input staged/nodes

# Spark: join relationships against the id map, partition and sort
spark-submit --class com.neo4j.dlt.Resolve dlt-spark.jar \
  --config dlt.toml --strategy strategy.toml

# Writer: relationships, wave by wave
dlt load --config dlt.toml --phase rels --input staged/resolved
dlt verify && dlt finalize
```

---

## Worked example: the patient journey model

```
Patient -[:FIRST_ENCOUNTER]-> Encounter
Patient -[:LAST_ENCOUNTER]->  Encounter
Encounter -[:NEXT]->          Encounter
Encounter -[:HAS_DIAGNOSIS]-> Diagnosis
Encounter -[:HAS_PROVIDER]->  Provider
```

`dlt plan` splits these into two waves by ownership:

**Wave 1 — the patient spine.** `FIRST_ENCOUNTER`, `LAST_ENCOUNTER` and `NEXT` all stay
within one patient's encounters. Grouping by `ownerKey` puts each patient's whole subgraph
in a single transaction, so no two transactions share a node. All three types load
concurrently with **zero contention, by construction** — nothing to retry, nothing to
verify afterwards.

**Wave 2 — the dimensions.** `HAS_DIAGNOSIS` and `HAS_PROVIDER` point at shared nodes that
many patients reference. These partition by the *dimension* side, so every relationship
into a given diagnosis lands on one worker and the supernode is never contended. The
hottest diagnoses get a dedicated serialised lane, since a 10M-degree node serialises
regardless and should not poison the other workers.

Partitioning the other way round — by encounter — is the tempting mistake: it protects
low-degree nodes that were never the problem and smears every supernode across all
workers.

Running wave 1 first also warms the encounter pages that wave 2 reads.

---

## Server preparation

Self-managed Neo4j. Apply before the load, revert after — `dlt` does not rewrite server
configuration. Full table in [PLAN.md §10](PLAN.md#10-verification-observability-operations).

| Setting | Why |
|---|---|
| `server.memory.pagecache.size` | Dominant factor — relationship creation touches both endpoint records |
| `db.tx_state.memory_allocation = OFF_HEAP` | Keeps large write transactions off the Java heap |
| `db.checkpoint.interval.*` | Relaxed so checkpoint I/O does not contend with writes |
| `db.tx_log.rotation.retention_policy` | **Bulk loads generate enormous logs; without this the disk fills mid-run** |
| `server.bolt.thread_pool_max_size` | Must exceed `node_workers + rel_workers`, or concurrency silently queues server-side |

No indexes or constraints on business data until `dlt finalize`. Create them afterwards —
they are a prerequisite for incremental (Day-1) loading.

---

## Roadmap

Day-0 bulk load is specified end to end. Day-1 incremental is designed but scheduled last.

| Milestone | Scope |
|---|---|
| M0 | Spike — driver throughput, ledger overhead, `elementId` seek behaviour. **Hard gate.** |
| M1–M2 | Node loading, exactly-once ledger, resume |
| M3–M4 | Key→id map, resolution, relationship loading |
| M5 | Contention planner — owner grouping, supernode lanes, adaptive concurrency |
| M6 | Model advisor agent and pattern catalog |
| M7 | Day-1 incremental loading |

**Open decisions** are listed at the end of [PLAN.md](PLAN.md) and
[spark/PLAN.md](spark/PLAN.md). The main one: whether the hybrid's writer reuses the Rust
loader or is a new JVM application — a deployment choice, since the Parquet contract is
identical either way.

---

## Related

[`../NeoModelAgent`](../NeoModelAgent) — a modelling and loading advisor that proposes
data models, derives strategy, and analyses query logs for model gaps. It treats `dlt`
as its execution engine: the agent emits `model.json` / `dlt.toml` / `strategy.toml`,
and consumes `dlt run-record` as evidence. Design stage.

## Background

- [`pre_plan_context.md`](pre_plan_context.md) — the original requirements
- [`PLAN.md`](PLAN.md) / [`spark/PLAN.md`](spark/PLAN.md) — full technical plans
- [`DECISIONS.md`](DECISIONS.md) / [`spark/DECISIONS.md`](spark/DECISIONS.md) — what was
  decided, why, and what each choice changed
