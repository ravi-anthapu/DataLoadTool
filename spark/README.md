# dlt-spark — build, deploy, use

The Spark half of the hybrid loader: **scan, profile and resolve**. Neo4j writes are
done by the Rust writer in [`../rust/`](../rust/), never by Spark.

Design: [`PLAN.md`](PLAN.md) · decisions: [`DECISIONS.md`](DECISIONS.md) ·
**managed clusters: [`DEPLOYMENT.md`](DEPLOYMENT.md)** · writer: [`../rust/README.md`](../rust/README.md)

**Validated end to end** against Spark 4.3.0 and Neo4j 2026.09.0 Enterprise —
877,483 relationships resolved on Spark, written by the Rust writer, all counts
reconciling. See [Results](#results).

---

## 1. Why PySpark and not Scala

The plan originally called for Scala. The hybrid decision removed the reason.

The *only* argument for Scala was Neo4j Java driver interop in executors — the Python
driver is roughly 10× slower. But under the boundary rule, **Spark never connects to
Neo4j**, so no driver is loaded in Spark at all and that cost cannot be incurred.

What remains is whether PySpark itself is slower, and the answer depends entirely on one
thing:

- **DataFrame / SQL operations execute in the JVM.** Python builds the logical plan,
  ships it once over Py4J, and has no per-row involvement. Performance matches Scala.
- **Python UDFs do not.** Every row crosses JVM→Python→JVM, costing 10–100×.

So the rule is simple: *zero Python UDFs → PySpark is performance-equivalent.* This
codebase has none — resolve is `read`, `join`, `hash`, `repartition`,
`sortWithinPartitions`, `to_json`, `write`, all native. The constraint is documented at
the top of `dlt_spark/resolve.py` and enforced by `main.py check`, which fails if a UDF
appears.

The payoff is deployment: no JAR, no sbt/Maven, no Scala toolchain. The artifact is an
8 KB zip.

**Switch to Scala if** writes ever move into Spark (the 10× driver cost returns), you
need per-row custom logic that cannot be expressed in Spark SQL, or JAR deployment fits
your operations better than keeping Python versions consistent across executors.

---

## 2. Requirements

| | |
|---|---|
| Python | 3.11+ (`tomllib` is stdlib from 3.11) |
| PySpark | 4.x (tested on 4.3.0); 3.5 should work, untested |
| Java | 17 or 21 (tested on Temurin 21) |
| Writer | the `dlt` binary from [`../rust/`](../rust/) |

```bash
pip install pyspark
```

No other Python dependencies. Nothing to compile.

---

## 3. Build

```bash
./build.sh
```

Produces:

```
dist/dlt_spark.zip   8 KB   ship with --py-files
dist/main.py                spark-submit entry point
```

That is the whole artifact. `build.sh` runs from `/tmp` deliberately — on macOS,
`~/Documents` is TCC-restricted and Python cannot use it as an import path or working
directory (see [§8](#8-known-environment-issues)).

---

## 4. Deploy

### Local / standalone

```bash
spark-submit --py-files dist/dlt_spark.zip dist/main.py \
  --config /path/to/dlt.toml resolve
```

### Managed clusters (Databricks, Synapse, EMR, …)

See [`DEPLOYMENT.md`](DEPLOYMENT.md). All file access goes through the Hadoop
FileSystem API, so `abfss://`, `s3a://`, `dbfs:/` and `gs://` work unchanged — the
question that needs answering is where the *writer* runs, not whether Spark can.

### YARN or Kubernetes

```bash
spark-submit \
  --master yarn --deploy-mode cluster \
  --py-files dist/dlt_spark.zip \
  --conf spark.sql.shuffle.partitions=2000 \
  --conf spark.executor.memory=16g \
  --conf spark.executor.cores=4 \
  --num-executors 40 \
  dist/main.py --config hdfs:///path/dlt.toml resolve
```

The config, model, input data and output directory must all be on storage both halves
can reach. In a cluster that means object storage or HDFS, not local paths.

### What Spark needs access to

| Path | Direction | Notes |
|---|---|---|
| `dlt.toml`, `model.json` | read | **the same files the writer uses** |
| node + relationship JSONL | read | see the input asks in [`PLAN.md`](PLAN.md) §6 |
| `storage.id_map` + `.generation` | read | produced by the writer's node phase |
| `storage.resolved_dir` | write | consumed by the writer's relationship phase |

Spark needs **no** Neo4j connectivity, credentials, or driver. If your Spark cluster
cannot reach Neo4j, that is correct and intended.

---

## 5. Usage

### Commands

| Command | Spark session | Purpose |
|---|---|---|
| `plan` | no | print the wave plan derived from `model.json` |
| `check` | no | verify the no-UDF constraint still holds |
| `profile` | yes | degree distributions and cardinalities → `profile.json` |
| `resolve` | yes | join against the id map → partitioned Parquet |

### The full pipeline

The two halves alternate. Each step is independently restartable.

```bash
DLT=../rust/target/release/dlt
CFG=/path/to/dlt.toml
export NEO4J_AUTH='neo4j:password'      # writer only; Spark never sees this

# 1. writer: index inputs, load nodes, emit the id map
$DLT --config $CFG scan
$DLT --config $CFG load-nodes

# 2. spark: statistics (optional) and the resolve join
spark-submit --py-files dist/dlt_spark.zip dist/main.py --config $CFG profile
spark-submit --py-files dist/dlt_spark.zip dist/main.py --config $CFG resolve

# 3. writer: import Spark's output and write the relationships
$DLT --config $CFG import-resolved --input <resolved_dir>
$DLT --config $CFG load-rels

# 4. writer: reconcile, clean up, build indexes
$DLT --config $CFG verify
$DLT --config $CFG finalize --create-indexes
```

**Ordering matters.** `resolve` must run *after* `load-nodes`, because it joins against
the id map that phase produces. Reloading nodes invalidates any existing resolved output
— see [§6](#6-the-staleness-guard).

### Output layout

```
<resolved_dir>/
├── manifest.json                      idmap_generation + per-type plan
└── <REL_TYPE>/wave=<n>/part=<k>/*.parquet
      columns: s (string), e (string), props (string, nullable JSON)
```

Each file is sorted by `(least(s,e), greatest(s,e))` — the consistent lock-acquisition
order the writer relies on for deadlock avoidance. Wave and partition travel in the
directory layout, so the scheduling decided at resolve time survives the handoff.

---

## 6. The staleness guard

Resolved output embeds the writer's **id map generation token**. The writer refuses to
import output built against a different one:

```
Error: resolved data is stale: it was built against id map generation ea15317fdd9be67c,
but the current id map is 3943946873867ef4. Re-run the Spark resolve job against the
current id map.
```

This exists because of a sharp edge found during testing: **Neo4j reuses element ids
after deletion.** A stale resolved dataset therefore does not fail to match — it matches
*different nodes*. Checking "do these ids exist?" is useless; only an explicit
generation token catches it. Rejection happens at import, before anything is written.

The writer also fails the run if a batch creates fewer relationships than it was given,
rather than warning. Loading a silent fraction of your relationships is worse than
stopping.

---

## 7. Results

Measured on a 16-core laptop: Spark 4.3.0 `local[8]`, Neo4j 2026.09.0 Enterprise,
237,943 nodes and 877,483 relationships.

### Correctness

```
resolve complete: 877483 rows, 0 dangling
  FIRST_ENCOUNTER:  25000 rows -> wave 1, 16 partitions by owner, no properties (fast path)
  LAST_ENCOUNTER:   25000 rows -> wave 1, 16 partitions by owner, no properties (fast path)
  NEXT:            187858 rows -> wave 1, 16 partitions by owner, no properties (fast path)
  HAS_DIAGNOSIS:   426767 rows -> wave 2, 16 partitions by end
  HAS_PROVIDER:    212858 rows -> wave 2, 16 partitions by end, no properties (fast path)

writer: imported 877483 rows, 914 batches committed, 0 failed
verify: all counts reconcile
```

Identical row counts to the all-Rust path, with the same wave plan — both halves read
the same `model.json` and implement the same rules.

### Profile output, which validates the plan from data

```
NEXT:          187858 rows, 187858 distinct start / 187858 distinct end, max end-degree 1
HAS_DIAGNOSIS: 426767 rows, 212858 distinct start /     60 distinct end, max end-degree 55309
```

`NEXT` is a chain (degree 1); `HAS_DIAGNOSIS` is a hub with 60 distinct ends and a
55,309-degree supernode. Exactly the classification the model-derived plan assigns,
confirmed independently from the data.

### Performance — read this before choosing the hybrid

| | Rust resolve | Spark resolve |
|---|---|---|
| 877,483 rows | **1 s** | **95 s** |

**Spark is ~95× slower at this size, and that is expected.** Local mode with 200 shuffle
partitions over 877k rows is nearly all fixed overhead: JVM startup, shuffle scheduling,
task dispatch. The single-process resolve just holds the map in memory and streams.

Spark wins only when the id map stops fitting in one machine's memory — the `large` tier
in [`../PLAN.md`](../PLAN.md) §5, around the 1B-node mark. **Below that, use the all-Rust
path.** The hybrid is for scale you cannot otherwise reach, not for speed at modest size.

### Property-shape detection, for free

Spark's JSON inference drops a column whose every value is an empty object — there is no
struct to infer. Rather than working around it, that *is* the detection mechanism for the
`none` property shape in [`../PLAN.md`](../PLAN.md) §6: 4 of 5 types were correctly
identified as property-less and take the two-id fast path.

---

## 8. Known environment issues

- **macOS `~/Documents` is TCC-restricted.** Python cannot use it as an import path or
  as a working directory; both fail with `Operation not permitted`. `build.sh` works
  around it by running from `/tmp`. Only affects local development on macOS.
- **Spark does not expand the config's globs.** Patterns are expanded before paths
  reach Spark, via `fsio.glob`, so an unmatched pattern fails immediately with a clear
  message rather than deep inside the analyzer.
- **All file IO goes through `fsio.py`**, which uses the Hadoop FileSystem API for any
  remote scheme and plain Python for local paths. An earlier version used `open()` and
  `glob` directly; both silently fail on object storage, which would have broken every
  cluster deployment.

---

## 9. Layout

```
spark/
├── README.md            this file
├── PLAN.md              hybrid design
├── DECISIONS.md         what was decided and why
├── build.sh             produces dist/
├── dist/                build output (gitignorable)
└── dlt_spark/
    ├── __init__.py
    ├── main.py          CLI: plan | check | profile | resolve
    ├── config.py        reads the writer's dlt.toml and model.json
    ├── fsio.py          storage access (local + Hadoop FileSystem)
    ├── profile.py       statistics
    └── resolve.py       the join, partitioning and sort
```

`plan_waves()` in `resolve.py` mirrors `rust/src/planner.rs`. They are deliberately
small and read the same model file; if they ever diverge the two halves will silently
plan differently, so keep them in step.
