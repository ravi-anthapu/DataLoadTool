# Usage

Three deployments, in increasing order of operational weight. Pick the lightest one that
fits — each later scenario adds moving parts to buy scale you cannot otherwise reach.

| | [1. All-Rust](#scenario-1--all-rust) | [2. Local Spark + Rust](#scenario-2--local-spark--rust) | [3. Spark cluster + Rust](#scenario-3--spark-cluster--rust) |
|---|---|---|---|
| Use when | id map fits in RAM | testing the hybrid before a cluster | id map does **not** fit in RAM |
| Rough ceiling | ~hundreds of millions of nodes | same as 1 | billions |
| Moving parts | one binary | binary + PySpark | binary + cluster + shared storage + orchestrator |
| Resolve speed (877k rows) | **1 s** | 95 s | depends on cluster |

**Start with scenario 1.** Spark only earns its place when the key→id map stops fitting
in one machine's memory — roughly the 1B-node mark. Below that it is pure overhead.
The handoff contract is identical in all three, so moving up later is a deployment
change, not a rewrite.

Reference: [`PLAN.md`](PLAN.md) · [`spark/PLAN.md`](spark/PLAN.md) ·
[`spark/DEPLOYMENT.md`](spark/DEPLOYMENT.md)

---

## Common to all three

### Build the writer

```bash
cd rust && cargo build --release        # → rust/target/release/dlt
```

<details>
<summary>macOS notes (TCC and Xcode)</summary>

If the project lives under `~/Documents`, cargo cannot `getcwd()` there:

```bash
export DEVELOPER_DIR=/Library/Developer/CommandLineTools   # if Xcode license unaccepted
cd /tmp && cargo build --release --manifest-path /path/to/rust/Cargo.toml
```
</details>

### Credentials

Never in the config file:

```bash
export NEO4J_AUTH='neo4j:yourpassword'
```

### Generate test data (optional)

Writes a working `dlt.toml` and `model.json` alongside the data. Deterministic, so it
reproduces exactly.

```bash
dlt gen --out testrun/data --patients 25000 --encounters 8 --diagnoses 60
# 237,943 nodes + 877,483 relationships
```

### Check the server before the first load

```bash
dlt --config testrun/dlt.toml doctor
```

Validates the assumptions the exactly-once design rests on, reports pre-existing indexes
and any concurrent transactions. Run it once per environment, not per load.

### Preconditions

- **Run in isolation.** No concurrent application transactions. The contention design
  assumes this loader's partitions are the only writers; an application transaction
  alongside can deadlock against batches that are otherwise disjoint by construction.
  `doctor` reports violations but will not refuse.
- **Inputs are immutable** for the duration of a run. Batch identity is derived from
  file byte ranges.
- **`nodeKey` is globally unique** across all labels. It is an ETL load surrogate and is
  not written to the graph.

---

## Scenario 1 — All-Rust

One binary, one machine. Everything local.

### Run

```bash
export NEO4J_AUTH='neo4j:yourpassword'
CFG=testrun/dlt.toml

dlt --config $CFG plan        # inspect the wave plan — no database needed
dlt --config $CFG load        # scan → nodes → resolve → rels → verify
dlt --config $CFG verify
dlt --config $CFG finalize --create-indexes
```

`load` runs every phase. The phases are individually runnable if you want to inspect
between them:

```bash
dlt --config $CFG scan
dlt --config $CFG load-nodes
dlt --config $CFG resolve
dlt --config $CFG load-rels
```

### What you should see

```
scan complete: 237943 node rows, 877483 relationship rows
nodes: 122/122 chunks committed, 0 failed, id map holds 237943 keys
resolve complete: 877483 rows, 0 dangling
rels: 913 batches committed, 0 failed
all counts reconcile
```

Roughly 10 s end to end on a 16-core laptop against a local Neo4j.

### Resuming

Safe at any time. Committed batches are detected via the ledger and skipped; batches of
unknown fate are resolved against it rather than guessed at.

```bash
dlt --config $CFG resume      # identical to `load`
```

### Config essentials

```toml
[run]
name  = "day0-prod"
model = "model.json"

[neo4j]
uri      = "neo4j://localhost:7687"
database = "neo4j"
auth_env = "NEO4J_AUTH"

[concurrency]
node_workers = 8      # in-flight node transactions
rel_workers  = 4      # in-flight relationship transactions

[storage]
control_db   = "state/control.sqlite"   # keep on LOCAL disk
id_map       = "state/idmap.tsv"
resolved_dir = "state/resolved"

[[nodes]]
label       = "Encounter"
files       = ["data/encounter/*.jsonl"]
owner_field = "ownerKey"     # enables zero-contention owner grouping

[[nodes]]
label    = "Patient"
files    = ["data/patient/*.jsonl"]
pk_field = "mrn"             # the real primary key, for post-load indexing
```

Two fields do most of the work:

- **`owner_field`** — lets relationships be grouped by owning root entity, so no two
  transactions share a node. Zero contention by construction.
- **`pk_field`** — the application's real primary key, inside `properties`. Used by
  `finalize --create-indexes` and by Day-1 loading. Temporal labels (anything with an
  `owner` in `model.json`) are deliberately **not** indexed.

---

## Scenario 2 — Local Spark + Rust

Same machine, but Spark does the resolve join. Mainly useful for validating the hybrid
before committing to a cluster.

> Expect this to be **slower** than scenario 1 at small scale — 95 s versus 1 s for
> 877k rows. Local Spark is almost entirely fixed overhead. You are testing the wiring,
> not the performance.

### Setup

```bash
pip install pyspark            # 4.x; needs Java 17 or 21
cd spark && ./build.sh         # → dist/dlt_spark.zip, dist/main.py
```

### Run

The two halves alternate. **Order matters**: `resolve` joins against the id map that
`load-nodes` produces.

```bash
export NEO4J_AUTH='neo4j:yourpassword'
CFG=$PWD/testrun/dlt.toml
DLT=rust/target/release/dlt
SPARK="spark-submit --py-files spark/dist/dlt_spark.zip spark/dist/main.py"

# 1. writer — index inputs and load nodes, producing the id map
$DLT --config $CFG scan
$DLT --config $CFG load-nodes

# 2. spark — statistics (optional) and the resolve join
$SPARK --config $CFG profile
$SPARK --config $CFG resolve

# 3. writer — import Spark's output and write the relationships
$DLT --config $CFG import-resolved --input testrun/state/resolved
$DLT --config $CFG load-rels

# 4. writer — reconcile and finish
$DLT --config $CFG verify
$DLT --config $CFG finalize --create-indexes
```

Without a `spark-submit` on PATH, run the module directly:

```bash
PYTHONPATH=spark/dist/dlt_spark.zip python3 spark/dist/main.py \
  --config $CFG --master 'local[8]' resolve
```

### What you should see

```
resolve complete: 877483 rows, 0 dangling
  NEXT:          187858 rows -> wave 1, 16 partitions by owner, no properties (fast path)
  HAS_DIAGNOSIS: 426767 rows -> wave 2, 16 partitions by end

imported 877483 rows from .../state/resolved
rels: 912 batches committed, 0 failed
all counts reconcile
```

Row counts and the wave plan are identical to scenario 1 — both halves read the same
`model.json` and implement the same rules.

### Spark-side commands

| Command | Spark session | Purpose |
|---|---|---|
| `plan` | no | print the wave plan |
| `check` | no | verify the no-UDF constraint still holds |
| `profile` | yes | degree distributions, cardinalities → `profile.json` |
| `resolve` | yes | the join → partitioned Parquet |

### If you re-load the nodes

Any existing resolved output becomes stale, because node ids change. The writer refuses
to import it:

```
Error: resolved data is stale: it was built against id map generation ea15317fdd9be67c,
but the current id map is 3943946873867ef4. Re-run the Spark resolve job.
```

Just re-run `resolve`. This guard exists because **Neo4j reuses element ids after
deletion** — stale ids do not fail to match, they match *different nodes*.

---

## Scenario 3 — Spark cluster + Rust

Databricks, Synapse, EMR, Dataproc, YARN or Kubernetes. Full detail in
[`spark/DEPLOYMENT.md`](spark/DEPLOYMENT.md); this is the operating summary.

### Storage layout

Everything crossing the boundary lives on storage both halves can reach:

```
abfss://data@acct.dfs.core.windows.net/dlt/
├── dlt.toml            read by BOTH halves
├── model.json          read by BOTH halves
├── data/               input JSONL
└── state/
    ├── idmap.tsv       writer writes, Spark reads
    ├── idmap.generation
    └── resolved/       Spark writes, writer reads
```

`abfss://`, `s3a://`, `gs://`, `dbfs:/` and `hdfs://` all work — file access goes through
the Hadoop FileSystem API, the same one Spark uses.

### Who needs what

| | Spark cluster | Writer host |
|---|---|---|
| Shared storage | yes | yes |
| Neo4j (Bolt 7687) | **no** | yes |
| Neo4j credentials | **no** | yes |
| Durable local disk | no | yes (control DB) |

The Spark cluster holding no database credentials and having no route to Neo4j is a
deliberate property, not an oversight.

### Deploy the Spark half

```bash
cd spark && ./build.sh
databricks fs cp dist/dlt_spark.zip dbfs:/FileStore/dlt/dlt_spark.zip
databricks fs cp dist/main.py       dbfs:/FileStore/dlt/main.py
```

As a Databricks job task:

```json
{
  "task_key": "resolve",
  "spark_python_task": {
    "python_file": "dbfs:/FileStore/dlt/main.py",
    "parameters": ["--config",
                   "abfss://data@acct.dfs.core.windows.net/dlt/dlt.toml",
                   "resolve"]
  },
  "libraries": [{ "whl": "dbfs:/FileStore/dlt/dlt_spark.zip" }],
  "new_cluster": {
    "spark_version": "15.4.x-scala2.12",
    "num_workers": 8,
    "spark_conf": { "spark.sql.shuffle.partitions": "2000" }
  }
}
```

Do not pass `--master`; the platform sets it. On DBR 14.3 and older (Python 3.10) add
`tomli` as a cluster library.

Elsewhere:

```bash
spark-submit --master yarn --deploy-mode cluster \
  --py-files abfss://.../dlt_spark.zip \
  --conf spark.sql.shuffle.partitions=2000 \
  --num-executors 40 --executor-cores 4 --executor-memory 16g \
  abfss://.../main.py --config abfss://.../dlt.toml resolve
```

Raise `spark.sql.shuffle.partitions` well above the default 200 — start at
`4 × total executor cores`.

### Where the writer runs

**Recommended: a VM or container next to Neo4j**, with the storage account mounted
(`blobfuse2`, `mount-s3`, `gcsfuse`):

```bash
blobfuse2 mount /mnt/dlt --config-file blobfuse.yaml
export NEO4J_AUTH=$(az keyvault secret show ... --query value -o tsv)
dlt --config /mnt/dlt/dlt.toml load-nodes
```

Keep `storage.control_db` on **local** disk, not the mount — SQLite needs POSIX locking
and real fsync, which object-storage mounts do not provide. Only `id_map` and
`resolved_dir` belong on shared storage.

### Running the writer on ephemeral compute

If the writer must run somewhere whose disk disappears — a Databricks driver node, a pod
with no persistent volume — set:

```toml
[safety]
recover_from_ledger = true
```

This makes the Neo4j ledger the durable record instead of local disk: markers are never
swept, node markers carry their ids, and every batch is checked against the ledger. You
can then lose local state entirely and resume without duplicating.

Costs one index seek per batch and a ledger that grows with the run (~8 GB per 10⁹
nodes, reclaimed by `finalize`). **Leave it off when disk is durable** — in the
recommended layout it is pure overhead.

### Orchestration

Every step is independently restartable, and re-running a completed step is safe.

| Step | Where | Command |
|---|---|---|
| 1 | writer | `dlt scan` |
| 2 | writer | `dlt load-nodes` |
| 3 | Spark | `main.py ... profile` *(optional)* |
| 4 | Spark | `main.py ... resolve` |
| 5 | writer | `dlt import-resolved --input <resolved>` |
| 6 | writer | `dlt load-rels` |
| 7 | writer | `dlt verify` then `dlt finalize --create-indexes` |

**Step 4 must follow step 2.** Typical wiring: ADF or Synapse Pipelines with Databricks
activities for Spark steps and a Container Instances activity for writer steps; Airflow
with `DatabricksSubmitRunOperator` plus `KubernetesPodOperator`; or a shell script,
which is entirely reasonable given how coarse the steps are.

---

## Incremental loads (Day 1)

> **Terminology.** The **initial load** (also called *Day 0*) is the first bulk load into
> an empty or unrelated graph. An **incremental load** (also called *Day 1*) is every
> load after it. Both names are used interchangeably here and in the config — the
> `[incremental]` section is also accepted as `[day1]`.


Off by default. Enable with `[incremental] enabled = true`, then:

```bash
dlt --config $CFG sync-ids     # rebuild the id map from the database — required
dlt --config $CFG load         # skip existing nodes, MERGE pairs that may connect
```

`sync-ids` is not optional and not a fallback. An incremental load is treated as
independent of any earlier load, because the graph may have changed in between and Neo4j reuses element ids
after deletion — an inherited map can point at the wrong node rather than at nothing.

**Only indexed labels are looked up.** Everything else is treated as new, because the
reason those labels have no index is that nothing needs to find one individually — see
[`rust/README.md`](rust/README.md) for the full argument. The practical consequence: an
incremental feed must carry only new rows for temporal labels, since nothing will
deduplicate them. To override, set `indexed = true` on the source and create the index.

It also means a relationship cannot point *back* at an unindexed node that is already in
the graph — extending an existing encounter chain, for example. For timelines, declare
`[nodes.chain]` and let the loader derive `NEXT` and the head/tail pointers instead of
feeding them: see [`INPUT-FORMATS.md`](INPUT-FORMATS.md). That is the supported way to
extend a chain across loads.

Each looked-up `[[nodes]]` source needs a way back from a stored node to the key the
feed uses:

```toml
pk_field           = "mrn"
surrogate_template = "P-{mrn}"      # derivable from a stored property
# or, when the surrogate is positional and cannot be derived:
store_key          = true
surrogate_template = "{nodeKey}"
```

Declare `cardinality` on every relationship type in `model.json`. Without it the default
is CREATE, which duplicates anything that already exists. Full detail and test results in
[`rust/README.md`](rust/README.md).

## Operating notes (all scenarios)

### Transient failures

Batch failures and server failures get opposite policies:

| Class | Policy |
|---|---|
| Deadlock, lock timeout | bounded `max_retries` with backoff |
| **Server unreachable** (restart, partition) | wait and probe for `unavailable_window`, default 30 m — not charged to the retry budget |
| Syntax, constraint, auth | no retry |

A server restart mid-load is waited out, including at connection time, which is the case
that matters on resume. Tested against a 100-second outage: the run completed with no
intervention.

```toml
[safety]
max_retries        = 5
unavailable_window = "30m"
probe_interval     = "10s"
```

### Starting over

```bash
dlt --config $CFG reset --yes
```

Deletes every node and relationship this tool created, the ledger, the control database,
the id map and the resolved output. Destructive and it asks.

### Post-load indexes

```bash
dlt --config $CFG finalize                   # dry run — lists what it would create
dlt --config $CFG finalize --create-indexes  # applies
```

Indexes only labels that are actually looked up. Temporal labels — anything with an
`owner` in `model.json` — are skipped, because they are reached by traversing from their
context node and never queried directly. This matters more than it sounds: measured on
real data, 1B nodes load in 30 minutes unindexed versus **8 hours** with two indexes
present, and temporal nodes typically outnumber context nodes ~100:1.

### Troubleshooting

| Symptom | Cause |
|---|---|
| `id map is empty — run dlt load-nodes first` | `resolve` ran before the node phase |
| `resolved data is stale: ... generation ...` | nodes were reloaded; re-run `resolve` |
| `created only N of M relationships` | resolved data references ids not in the database — re-resolve |
| `no files matched [...]` | glob did not match; check paths are relative to the config's directory |
| `server unreachable` after waiting | outage exceeded `unavailable_window`; the run is resumable |
| Count mismatch in `verify` | a previous partial run left data; `reset --yes` and reload |
