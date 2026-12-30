# Decision log — Spark planning discussion, 2026-12-29

Record of the discussion that produced [`PLAN.md`](PLAN.md) in this directory.

Continues from [`../DECISIONS.md`](../DECISIONS.md), which covers the standalone Rust
plan. The verbatim session transcript is not in this repository — it contains credentials
and a third party's schema.

---

## Starting question

> "Now that we have the standalone application in Rust plan, can you generate the plan to
> do the same in a Spark cluster? If any of the input options make life difficult let me
> know."

---

## Finding that drove everything: the two halves have opposite fits

| Phase | Spark fit |
|---|---|
| Scan | Good |
| Profile / statistics | **Excellent** — degree histograms and hot-side detection are one-line aggregations, better than the bespoke Rust code |
| Resolve (key→id join) | **Excellent** — this *is* a distributed shuffle-hash join |
| Node write | **Poor** |
| Relationship write | **Poor** |

The write phases are not a poor fit because Spark is slow. They are bounded by a single
Neo4j instance, so Spark adds no throughput there and subtracts control — while its
execution model (task retry, speculative execution, lineage recomputation) actively
re-executes `CREATE`, turning exactly-once from a solved sub-problem into the dominant
design constraint.

---

## Confirmed decisions

### 1. Hybrid architecture — Spark for scan/profile/resolve, plain Neo4j driver for writes

> "I would agree on the hybrid aspect. Leverage Spark aspects for the scan/profile/resolve
> aspects. Leverage simple Neo4j driver for writes."

Formalised as the **boundary rule**: *Spark never connects to Neo4j; the writer never does
distributed computation.* Everything crosses as Parquet on shared storage.

**What this eliminated** — three of the four serious problems in the all-Spark design:

- **The exactly-once problem became a non-problem in Spark.** Spark now only writes
  Parquet, and its file-output commit protocol already handles retry and speculation
  correctly. Dropped: mandatory per-task ledger pre-checks, the `spark.speculation`
  lockdown, the lineage-recomputation hazard, and the config pre-flight assertions.
  `../PLAN.md` §4's protocol applies unchanged in the writer, where it was already solved.
- **Adaptive concurrency came back.** AIMD was the biggest functional regression in the
  all-Spark design, since Spark cannot change parallelism mid-job. A single-process writer
  can.
- **JSON parsing left the hot path entirely.** Spark converts JSONL to typed Parquet for
  nodes as well as relationships, so the writer reads typed columns throughout. This makes
  the whole "transcode, don't parse" analysis in `../PLAN.md` §4 moot for this deployment,
  along with its M0 benchmark.

**What it also deleted from the standalone plan:** DuckDB entirely, the `IdResolver`
trait, the `[scale]` tiers, and the sharded external hash join (~2 weeks of engineering).
**This answers open question 1 in `../PLAN.md` — no scale tiers need to ship**, because
scale is now Spark's problem and it scales horizontally.

### 2. Do not use the Neo4j Spark Connector

> "Don't use the existing Neo4j Spark loader api. That can make things difficult."

Reinforced the right answer. Beyond the already-known blocker — it is a DataSource sink
and does not return values, so it cannot hand back generated node ids — its own retry
behaviour would have been an unaudited replay source stacked on top of Spark's.

All Neo4j interaction is custom code over the Java driver (or the Rust driver; see
open item 1). Day-1 `sync-ids` uses a custom parallel range reader rather than the
connector. With the hybrid decision, there is now no place the connector could be used
even if someone wanted to.

### 3. Group by owner; make each owner's subgraph one transaction

> "On the union find aspect, when there is chain of events won't it make sense to make it
> to the single transaction for a given customer etc, so that it won't have negative
> impact on locking. If you are concerned about context nodes, then I agree that we might
> have to look at locking contention. Most of the time this is not a huge issue to
> separate out."

This was the best reframe of the session and it changed both plans.

Union-find was never solving a real problem — it was *recovering* ownership that the ETL
already knows. With an `ownerKey` column, the grouping key **is** the component id, and it
is a `groupBy`.

The transaction-boundary point upgrades the guarantee: **transaction boundary = owner
boundary.** A transaction touches only nodes belonging to its own owners, no two
transactions share an owner, so zero contention holds **by construction rather than by
discovery** — nothing to verify afterwards.

Practical refinements added:

- **Bin-pack whole owners** rather than one transaction per owner. Thousands of tiny
  customers in one transaction is fine; they are mutually disjoint, so packing preserves
  the no-sharing property.
- **Never split one owner across concurrently-running transactions.** Splitting within a
  partition is safe, since a partition is processed sequentially by one worker.
- **Oversized owners** split into sequential batches within one partition, so they never
  run concurrently with themselves.
- Secondary benefit beyond locking: packing by owner keeps a chain's records allocated
  together rather than interleaved with other owners' writes, helping store locality.

**Agreed on context nodes:** shared-facing types are the only place genuine contention
lives, and isolating them into their own wave is cheap. Model 3 = six owned types in
wave 1, `HAS_CONTEXT` in wave 2. Model 2 splits identically — patient spine owned, the
three dimension types shared-facing.

**Propagated back to `../PLAN.md` §7**, where owner-grouping is now step 0 of Layer 3 and
union-find is demoted to the fallback for undeclared ownership.

---

## Input asks — the requested feedback

Three matter, in descending order of impact. Full detail in [`PLAN.md`](PLAN.md) §6.

1. **`.gz` is not splittable (critical).** A single 100 GB `.gz` file reads on one core
   regardless of cluster size — the most likely way the Spark half underperforms the
   single-machine Rust loader. Standard zstd framing is also not splittable under common
   Hadoop codecs. Ask: many files of ~128 MB–1 GB, or uncompressed, or bzip2.
2. **Parquet instead of JSONL upstream (high).** An order of magnitude on parsing, and it
   subsumes #1 entirely.
3. **`ownerKey` on node rows (high — now load-bearing).** Decision 3's entire strategy
   rests on it. The ETL already knows it; it is one extra column, and it turns the
   contention strategy from an expensive analysis into a `groupBy`. Carrying it on
   relationship rows too would remove even the join against node rows.

Minor: many small files; string keys inflating shuffle volume (optional).

Explicitly **not** problems: relationship rows carrying no endpoint labels (fine, because
keys are globally unique), and sparse properties (nulls are free in Parquet).

---

## Still open

1. ~~**Writer implementation: reuse the Rust loader, or build a small JVM app?**~~
   **Settled: reused the Rust loader.** The only addition needed was a Parquet
   row-range reader (`rust/src/parquet_io.rs`) plus an `import-resolved` command —
   roughly 150 lines. A JVM writer remains justifiable on purely operational grounds,
   and the Parquet contract is unchanged either way.
2. **Schema authoring workflow** — carried over from `../DECISIONS.md`; `dlt infer-schema`
   plus a human pass.

## Highest-risk items

- **H0 gate on driver write throughput**, same as `../PLAN.md` M0.
- **Non-splittable input** (ask #1) — the largest performance risk in the Spark half.
- **Boundary-rule erosion** — "just one quick lookup from Spark" is how this design decays.
  Keeping the Neo4j driver off the Spark classpath makes it structurally hard to violate.


---

## Implementation findings, 2026-12-29

The Spark half was built and run end to end. Code: [`dlt_spark/`](dlt_spark/);
build/deploy/usage: [`README.md`](README.md). Four things changed.

### PySpark replaces Scala

The Scala recommendation rested entirely on Neo4j Java driver interop. The boundary rule
had already removed that: Spark never connects to Neo4j. What is left — scan, profile,
resolve — is pure Spark SQL, which executes in the JVM regardless of API language.

The real risk was Python UDFs, which serialise per row and cost 10-100x. None are needed,
so the constraint is documented in the code and enforced by a `check` command. Deployment
gets much simpler: an 8 KB zip rather than a JAR and a Scala toolchain.

### Neo4j reuses element ids after deletion

The sharpest finding, and it invalidated a guard that had looked reasonable.

A resolved dataset built against a previous load does **not** fail to match — because
Neo4j recycles element ids, it matches *different nodes*. A sampling check ("do these ids
exist?") returns healthy-looking answers and the load proceeds to write wrong data.

Fixed with an explicit **id map generation token**: the writer stamps one beside the id
map, Spark copies it into `manifest.json`, and the writer refuses any import whose token
does not match. Rejection happens before anything is written.

### Short-count batches now fail the run

A batch whose `MATCH` found no endpoints still commits — it just creates nothing. The
loader warned and reported success. Testing produced a run that loaded 38% of its
relationships and exited 0.

Resolve already filters dangling rows, so at load time every row should match; a short
count means the resolved data and the database have diverged. That is now an error. The
batch is still recorded as committed (it did commit, and must never be replayed), but the
run fails.

### Spark's JSON inference detects property-less types for free

Spark drops a column whose every value is an empty object, because there is no struct to
infer. Rather than a problem to work around, that is exactly the `none` property shape
from `../PLAN.md` §6 — 4 of 5 test types were correctly identified and take the two-id
fast path.

### Measured: Spark is 95x slower at small scale

877,483 rows: **1 s** all-Rust, **95 s** on Spark `local[8]`. Nearly all of it is fixed
overhead — JVM startup, 200-way shuffle scheduling, task dispatch — against a
single-process resolve that just holds the map in memory and streams.

This is worth stating plainly in the docs, because it is the opposite of the intuition
the hybrid invites. **Spark earns its place only when the id map stops fitting in one
machine's memory** (the `large` tier, around 1B nodes). Below that the all-Rust path is
strictly better. The hybrid buys reach, not speed.


---

## Managed-cluster portability, 2026-12-29

Asked whether the Spark half can run on Databricks/Azure/etc. It can — but auditing the
code against that target found four things that worked locally and would have failed
silently or loudly on a cluster:

| Issue | Why it breaks |
|---|---|
| `glob.glob()` for input paths | Python's glob cannot see `abfss://` or `s3a://`; returns empty |
| `open()` to write `manifest.json` | local filesystem only |
| `open()` to read the generation token | same |
| `import tomllib` | stdlib only from Python 3.11; DBR 14.3 and older ship 3.10 |

All four now route through `dlt_spark/fsio.py`, which uses the **Hadoop FileSystem API**
via py4j — the same API Spark uses internally, so every scheme the cluster can read
works with no cloud SDKs and no extra dependencies. `tomllib` falls back to `tomli`.

A testing note worth keeping: the first version of the `fsio` test appeared to pass but
did not exercise the Hadoop path at all. `is_remote()` treats `file://` as local, so the
test fell through to Python and wrote to a literal `file:` directory. The Hadoop
implementations are now exposed separately (`hadoop_read_text`, `hadoop_write_text`,
`hadoop_glob`) specifically so they can be tested against `file://` without a cloud
account — verified round-tripping through the JVM API.

### The real deployment question is the writer, not Spark

Spark is the easy half: a 10 KB zip, `--py-files`, done. The writer needs three things a
managed Spark cluster does not provide well — Neo4j network access, durable local disk
for the SQLite control database, and a long-lived process. A Databricks driver node has
none of them reliably.

Recommended: run the writer on a VM or container near Neo4j with the shared storage
mounted (blobfuse2 / mount-s3 / gcsfuse), keeping `control_db` on **local** disk because
object-storage mounts do not give SQLite the semantics it needs.

**Known gap:** the writer reads local filesystem paths only. Native object-store support
would remove the mount requirement and is a contained change, but was not needed to make
the hybrid work.
