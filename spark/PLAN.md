# DataLoadTool — Hybrid Spark + Driver Plan

> **Implemented and validated.** The Spark half exists in [`dlt_spark/`](dlt_spark/) and
> has been run end to end against Spark 4.3.0 and Neo4j 2026.09.0. Build, deployment and
> usage: [`README.md`](README.md). Three things below changed as a result and are marked
> **[revised]**.

**Decision: Spark for scan, profile and resolve. A plain Neo4j driver application for all
writes.** This document specifies that split.

Baseline: [`../PLAN.md`](../PLAN.md). Requirements, data model semantics, the contention
theory in §7 and the agent design in §8 carry over unchanged and are cross-referenced
rather than repeated.

---

## 1. Architecture and the boundary rule

```
  ┌──────────────── SPARK ────────────────┐   ┌──── WRITER ────┐
  │ 1 Scan    JSONL → typed Parquet       │
  │ 1b Profile  degrees, cardinality,     │
  │             supernodes → strategy     │
  └───────────────────────────────────────┘
                     │ nodes.parquet
                     ▼
                                              ┌────────────────┐
                                              │ 2 Node write   │
                                              │   CREATE       │
                                              │   + ledger     │
                                              └────────────────┘
                     │ idmap.parquet                  │
                     ▼                                │
  ┌───────────────────────────────────────┐          │
  │ 3 Resolve  rels ⋈ idmap               │◀─────────┘
  │            partition + sort           │
  │            → resolved.parquet         │
  └───────────────────────────────────────┘
                     │ resolved.parquet + manifest
                     ▼
                                              ┌────────────────┐
                                              │ 4 Rel write    │
                                              │   wave by wave │
                                              └────────────────┘
                                              │ 5 Verify/final │
                                              └────────────────┘
```

### The boundary rule

> **Spark never connects to Neo4j. The writer never does distributed computation.**

Everything crosses the boundary as Parquet on shared storage. Holding this line is what
makes the design simple, and it is worth defending against the temptation to "just have
Spark do one quick lookup":

- No Neo4j driver on executors, no connection pooling inside tasks, no cluster→database
  network path, no per-task session lifecycle.
- All Neo4j I/O — writes, the ledger protocol, Day-1 reads — lives in one single-process
  component that is straightforward to reason about and test.
- Consistent with the decision not to use the Neo4j Spark Connector; there is now no
  place it could be used even if someone wanted to.

---

## 2. What this split eliminates

The all-Spark variant had four serious problems. Three disappear outright, which is the
substance of why the hybrid is the right call.

**Exactly-once stops being a Spark problem.** Spark now only produces Parquet, and
Spark's file-output commit protocol already handles task retry and speculative execution
correctly for file writes. The `CREATE`-replay hazard existed only because writes ran
inside tasks. Gone: the mandatory ledger pre-check per task, the `spark.speculation`
lockdown, the lineage-recomputation hazard, and the config pre-flight assertions.
`../PLAN.md` §4's protocol applies unchanged in the writer, where it was already solved.

**Adaptive concurrency comes back.** The AIMD controller from `../PLAN.md` §7 Layer 5 was
the biggest functional regression in the all-Spark design, because Spark cannot change
parallelism mid-job. A single-process writer can. So can per-wave rebalancing, supernode
lanes, and precise `node_workers`/`rel_workers` control — all recovered, exactly as
specified in the standalone plan.

**JSON parsing leaves the hot path entirely.** Spark converts JSONL to typed Parquet in
the scan phase, for nodes as well as relationships. The writer therefore reads typed
columns throughout and builds PackStream straight from typed memory. The entire
"transcode, don't parse" analysis in `../PLAN.md` §4 becomes moot for this deployment —
along with the perfect-hash key matching and the M0 transcode benchmark. The declared
per-label schemas are still required, but now as the Spark read schema rather than as a
transcoder specialisation.

**One problem remains:** distributed component detection for partition planning — see §5.

### Simplifications to the standalone plan

The hybrid also deletes machinery from `../PLAN.md`:

| Dropped | Why |
|---|---|
| DuckDB entirely | Its job was the out-of-core resolution join. Spark does that now. The writer keeps only SQLite for batch state. |
| The `IdResolver` trait | Same reason. |
| `[scale]` tiers (`small`/`medium`/`large`) | Scale is Spark's problem now, and it scales horizontally. **This answers open question 1 in `../PLAN.md`: no tiers need to ship.** |
| The sharded external hash join | Spark's shuffle is one. ~2 weeks of engineering removed. |

---

## 3. The contract between the halves

Two handoffs on shared storage (S3/ADLS/GCS/HDFS). This is the whole interface; get it
right and the two sides can be developed and tested independently.

> **[implementation status]** Handoff 3 — the big one, and the reason Spark is here — is
> built and tested as Parquet. Handoffs 1 and 2 are **not yet implemented as specified**:
> nodes are still read from JSONL by the writer directly, and the id map crosses as TSV
> rather than bucketed Parquet. Both work and neither is on the critical path, since the
> node phase is ~1/5 the volume of relationships. Moving them to Parquet is a
> straightforward extension that would also enable the shuffle-free bucketed join.
>
> Implemented columns for handoff 3 are `s`/`e` as **strings** (elementIds), not
> `BIGINT` — matching what the writer's id map holds today. See `../rust/README.md`
> for the `id()`-vs-`elementId()` note.

### Handoff 1 — Spark → writer: nodes

```
staged/nodes/<Label>/part-*.parquet
```

Columns: `node_key STRING`, plus one nullable typed column per declared property
(`../PLAN.md` §2). Absent properties are nulls and cost nothing; the writer drops them
when building the Bolt map, so the sparseness guarantee holds unchanged.

### Handoff 2 — writer → Spark: the id map

```
staged/idmap/bucket=<k>/part-*.parquet
```

Columns: `node_key STRING`, `node_id BIGINT`, `label_id SMALLINT`, `run_id SMALLINT`.
**Bucketed by `hash(node_key)`** so the resolution join can avoid a shuffle on this side.

### Handoff 3 — Spark → writer: resolved relationships

```
staged/resolved/<REL_TYPE>/wave=<n>/part=<k>/part-*.parquet
```

Columns: `start_id BIGINT`, `end_id BIGINT`, plus nullable typed property columns.
Property-less types carry only the two id columns — the fast path in `../PLAN.md` §6
applies, and it matters more here because it also shrinks shuffle volume.

Each file is **sorted by `(least(start_id,end_id), greatest(start_id,end_id))`**, which
gives the consistent lock-acquisition order the writer needs for deadlock avoidance.

Alongside it, `staged/resolved/manifest.json` carries what the writer must not re-derive:
per type, the wave number, partition count, property shape (`none`/`uniform`/`mixed`),
expected row counts per file, and supernode-lane assignments. This is `strategy.toml`
(`../PLAN.md` §8) resolved against actual data.

### Batch identity — **[implemented]**

`../PLAN.md` §4's content-addressed scheme carries over with Parquet files replacing
JSONL files as the chunk source. Verified: a `SIGKILL` mid-load over Parquet chunks left
4 batches indeterminate, all 4 were resolved correctly against the ledger, and counts
reconciled.

```
batch_id = blake3(run_id ‖ parquet_file_path ‖ start_row ‖ row_count)
```

Parquet files are immutable once committed and row order within a file is fixed, so a
chunk is deterministically re-readable — which is exactly the property the exactly-once
protocol depends on. **No new protocol is required**; the standalone design works as
written.

---

## 4. Spark side

### Scan

JSONL → typed Parquet, using the declared per-label and per-type schemas as an explicit
`StructType`. Never infer: inference costs an extra pass, cannot distinguish `long` from
`double` reliably, and will always get temporal properties wrong (`../PLAN.md` §4).
Rows failing schema validation route to `_rejects` under the existing
`on_schema_drift` policy.

This phase also records per-file row counts for the verification phase.

### Profile — where Spark clearly beats the standalone design

Statistics that needed bespoke code in Rust are one-line aggregations:

```scala
rels.groupBy($"start_id").count()
    .agg(max("count"), expr("percentile_approx(count, 0.999)"))   // degree, hot side
rels.select($"end_id").distinct().count()                          // cardinality
```

Output feeds `strategy.toml` exactly as in `../PLAN.md` §8. The advisor agent and pattern
catalog are unchanged and shared between deployments — they operate on statistics and
emit a strategy file, neither of which is runtime-specific.

### Resolve — the reason Spark is here

```scala
val resolved = rels
  .join(idMap.as("s"), $"startNode" === $"s.node_key")
  .join(idMap.as("e"), $"endNode"   === $"e.node_key")
  .select($"s.node_id" as "start_id", $"e.node_id" as "end_id", $"props.*")
  .withColumn("part", pmod(hash($"<partition_key>"), lit(numPartitions)))
  .repartition($"part")
  .sortWithinPartitions(least($"start_id", $"end_id"), greatest($"start_id", $"end_id"))
```

Bucketing the id map on `node_key` (handoff 2) lets Spark skip the shuffle on that side —
worth real money at 5B rows and the main reason the bucketing is specified.

Dangling references: `LEFT JOIN` + null filter into `_rejects`, same policy knob as
standalone.

Use explicit hash partitioning on a key column rather than bare `.repartition(n)`. Not
for correctness any more — Spark's commit protocol covers that now — but because the
partition column is a planning artefact the writer consumes, and it should mean what the
strategy says it means.

---

## 5. Partition planning: group by owner, don't discover components

The earlier draft treated distributed connected components as the hard remaining problem.
It is not a problem to solve — it is a problem to **avoid**, and the way to avoid it is
to stop trying to rediscover something the ETL already knows.

### The rule

> **Transaction boundary = owner boundary.** Group owned relationships by their owning
> root entity and write each owner's subgraph inside a single transaction. Never split one
> owner across two concurrent transactions.

Given an `ownerKey` column (§6 ask #3), this is a `groupBy` — no graph algorithm, no
iteration, no shuffle-per-round. **The grouping key *is* the component id.** Union-find
existed only to recover ownership from edge structure when nobody had written it down; if
it is written down, the whole question evaporates.

Zero contention then holds **by construction rather than by discovery**, which is a
stronger guarantee than the standalone plan's: a transaction touches only nodes belonging
to its own owners, no two transactions share an owner, therefore no two transactions ever
contend. There is nothing to verify after the fact.

### Batching

One transaction per owner is right in principle but wrong in practice at the extremes, so:

- **Bin-pack whole owners into a batch** up to `max_batch_bytes` / `rel_batch_rows`.
  Thousands of tiny customers in one transaction is fine — they are mutually disjoint, so
  the no-sharing property is preserved under packing.
- **Never split an owner across concurrently-running transactions.** Splitting within a
  partition is fine, because a partition is processed sequentially by one worker.
- **Oversized owners** (a customer with millions of events) exceed any sane transaction
  and must split. They split into sequential batches *within the same partition*, so they
  still never run concurrently with themselves.

Packing by owner also keeps a chain's relationship records allocated together rather than
interleaved with other customers' writes, which helps store locality — a secondary benefit
beyond locking.

### Which types this applies to

Split each relationship type by whether both endpoints are owned by the same root:

| Class | Example (Model 3) | Strategy |
|---|---|---|
| **Owned** — both endpoints under one root | `FIRST`, `LAST`, `NEXT`(Day), `FIRST_EVENT`, `LAST_EVENT`, `NEXT`(event) | group by `ownerKey`, co-schedule all owned types in one wave, zero contention |
| **Shared-facing** — one endpoint is a dimension | `HAS_CONTEXT` | separate wave, partition by `hash(context_id)`, supernode lanes |

This is the same two-wave result as before, reached more directly. Model 2 splits
identically: the patient spine is owned, `HAS_DIAGNOSIS` / `HAS_PRESCRIPTION` /
`HAS_PROVIDER` are shared-facing.

Shared-facing types are where genuine contention lives, and separating them into their own
wave is cheap — it is one extra job in the sequence. That is the right place to spend the
contention-management effort, because it is the only place it is needed.

### Fallbacks when `ownerKey` is absent

In priority order, and all strictly worse than having the column:

1. **Derive ownership with one join per declared level.** `Event → Day → Customer` is two
   joins — tractable, bounded, and sufficient for Models 2 and 3 specifically.
2. **Hot-side hash partitioning** (`../PLAN.md` §7 Layer 3, case 2) — needs only a
   `groupBy`/`count`. Always available, but gives up the zero-contention guarantee for
   spine-shaped types.
3. **Union-find in the writer process**, which is single-process anyway. At roughly
   12 bytes per edge this is viable into the low billions of edges on a large machine.
   A last resort, not a plan.

Distributed connected components via GraphFrames is **not** on this list. It is iterative
with a shuffle per round and the round count scales with chain diameter, which for a long
`NEXT` chain is exactly the bad case.

---

## 6. Input options that make this harder — requested feedback

Three matter a great deal, in descending order of impact.

### #1 — `.gz` compression destroys parallelism (critical)

**gzip is not splittable.** A single 100 GB `.gz` file is read by exactly one task on one
core regardless of cluster size. This is the most likely way the Spark half underperforms.
Standard zstd framing is also not splittable under common Hadoop codecs — verify against
your distribution rather than assuming.

The standalone loader is unaffected, because it chunks by byte offset after decompressing
locally.

**Ask, any one of:** emit **many files of ~128 MB–1 GB each** (compression is then fine,
since parallelism comes from file count); or emit **uncompressed**; or use **bzip2**
(splittable, slow); or best, see #2.

### #2 — JSON Lines costs an order of magnitude versus Parquet (high)

Spark's JSON reader parses text per row. Parquet is columnar, typed, compressed,
splittable and column-pruned.

**Ask:** if the ETL can emit Parquet directly, take it — it subsumes #1 entirely and
removes the scan phase almost completely. If not, the JSONL→Parquet conversion in §4 is
still worth doing once up front rather than re-parsing JSON in every phase.

### #3 — Node rows carry no ownership key (high — now the load-bearing ask)

§5's entire strategy rests on this column. A `NEXT` row between two encounters does not
say which patient owns them, and without that, grouping by owner is impossible and every
fallback is materially worse.

**Ask: have the ETL emit an `ownerKey` field on node rows** — each `Encounter` carries its
`Patient` key, each `Day` its `Customer` key, each `Event` its `Day` or `Customer` key.
The ETL already knows this; it is one extra column.

The payoff is disproportionate: it turns the contention strategy from an expensive
analysis into a `groupBy`, and it upgrades the zero-contention result from *discovered
and verified* to *true by construction*. **Highest-leverage change available, by a wide
margin.**

For relationship rows the owner can be carried directly too (`ownerKey` alongside
`startNode`/`endNode`), which removes even the join against node rows. Worth doing if the
ETL can manage it; the node-side column alone is enough.

### #4 — Many small files (moderate)

Thousands of small files means scheduling overhead dominates. Target the same
128 MB–1 GB range as #1; coalesce during scan if the input is already fragmented.

### #5 — String node keys inflate shuffle volume (minor, optional)

Resolution shuffles both sides on `node_key`. A dense integer surrogate alongside the
business key would cut shuffle bytes materially at 5B rows. Only worth doing if
resolution proves to be the bottleneck — do not complicate the ETL pre-emptively.

### Not a problem

- **Relationship rows carrying no endpoint labels** — fine, because keys are globally
  unique. This would have been serious otherwise.
- **Sparse properties** — nulls are free in Parquet and dropped before the Bolt map.

---

## 7. Writer implementation: Rust reuse vs. a new JVM app

The writer's *contract* is identical either way — read Parquet, apply `../PLAN.md` §4's
ledger protocol, sequence waves, enforce concurrency, build typed Bolt maps. Only the
implementation language differs.

**Recommended: reuse the Rust loader from `../PLAN.md`.** It already specifies everything
the hybrid needs — the ledger state machine, AIMD control, supernode lanes, wave
sequencing — and the hybrid *deletes* roughly a third of it (DuckDB, `IdResolver`, scale
tiers, the JSON transcoder). The remaining change is swapping the JSONL chunk reader for a
Parquet row-range reader, which `arrow`/`parquet` already cover. This is the smaller
build by a wide margin.

**Alternative: a small JVM application** using the Neo4j Java driver. Worth choosing only
on operational grounds — if the team is a JVM shop and shipping a Rust binary into the
environment is friction. The cost is re-implementing the control machinery the Rust plan
already specifies. It is a plain application, not a Spark job, either way.

Note this is a deployment choice, not an architectural one, and it can be deferred past
the Spark work: the Parquet contract in §3 is the same for both.

---

## 8. Day-1 incremental

Mostly as `../PLAN.md` §9. Two changes:

- The three-way `old_old` / `new_old` / `new_new` classification is a Spark join against
  the `run_id` column of the id map — cheap, and it was already free in the standalone
  design.
- **`dlt sync-ids` runs in the writer, not in Spark**, per the boundary rule. It partitions
  the key space and runs parameterised range queries against the post-load key index,
  writing results as Parquet for Spark to consume:

  ```cypher
  MATCH (n:Patient) WHERE n.nodeKey >= $lo AND n.nodeKey < $hi
  RETURN n.nodeKey AS key, id(n) AS id
  ```

  Read-only, so none of the exactly-once machinery applies and failed ranges simply rerun.

---

## 9. Orchestration

The pipeline alternates between engines, so something must sequence it: Spark scan/profile
→ writer nodes → Spark resolve → writer rels → verify. Airflow, a Databricks workflow, or
a shell script all work; the steps are coarse and each is independently restartable
because state lives in Parquet and in the writer's SQLite + the Neo4j ledger.

Make each step idempotent at the step level — re-running "writer nodes" against the same
staged Parquet must be safe, which §3's batch identity already guarantees.

---

## 10. Milestones

| # | Deliverable | Est. | Exit criterion |
|---|---|---|---|
| **H0** | **Spike** | 1 wk | Driver write throughput (as `../PLAN.md` M0 gates 1–3); Parquet row-range reader; bucketed-join shuffle avoidance confirmed. Hard gate. |
| H1 | Spark scan: JSONL → typed Parquet, schema handling, rejects | 1.5 wk | Node and rel Parquet produced at full scale |
| H2 | Spark profile → `strategy.toml` | 1 wk | Statistics drive a generated strategy |
| H3 | Writer: node phase, ledger protocol, id map output | 2.5 wk | Kill -9 mid-load → exact node count, no duplicates |
| H4 | Spark resolve: join, partition, sort, manifest | 1.5 wk | 5B-row join completes; shuffle avoided on bucketed side |
| H5 | Writer: rel phase, waves, AIMD, supernode lanes | 2.5 wk | End-to-end Day-0 load |
| H6 | Partition planning (declared ownership + hot-side fallback) | 1.5 wk | Models 2 and 3 load with measured low contention |
| H7 | Verify, finalize, orchestration | 1 wk | Counts reconcile; pipeline runs unattended |
| H8 | Day-1 incremental | 2.5 wk | Correct against a Day-0 database |

H1/H2 and H3 can overlap once the handoff-1 schema is fixed — the Spark and writer halves
are independent past the Parquet contract, which is the main scheduling benefit of the
split.

---

## 11. Risks

| Risk | Impact | Mitigation |
|---|---|---|
| Non-splittable input gives one-core reads | High | §6 ask #1 — the single biggest performance risk in the Spark half |
| `ownerKey` not available from ETL | High | §5 falls back to per-level joins, then hot-side partitioning; both work but lose the by-construction guarantee. §6 ask #3 is the fix and it is cheap |
| Oversized single owner exceeds transaction limits | Medium | Split into sequential batches within one partition (§5); `max_batch_bytes` cap already enforced |
| Driver write throughput insufficient | High | H0 gate, same as `../PLAN.md` M0 |
| Boundary rule erodes ("just one lookup from Spark") | Medium | Stated as an explicit rule in §1; no Neo4j driver on the Spark classpath makes it structurally hard to violate |
| Staged Parquet storage cost / lifecycle | Medium | Three staged datasets at full scale; set retention on `staged/` and delete after `finalize` |
| Orchestration gaps between steps | Low–Medium | Each step independently restartable; step-level idempotence required (§9) |

Notably absent versus the all-Spark design: speculative execution, lineage recomputation,
cluster-overwhelms-Neo4j, and loss of adaptive concurrency. Those were its four worst
risks and the split removes all of them.
