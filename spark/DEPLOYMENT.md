# Running on a managed Spark cluster

Databricks, Azure Synapse, HDInsight, EMR, Dataproc, or plain YARN/Kubernetes.

**Short answer: yes.** The Spark half is a 10 KB zip with no compiled dependencies and
no cloud SDKs, and all its file access goes through the Hadoop FileSystem API, so any
storage the cluster can read works unchanged.

The part that needs thought is not Spark. It is **where the writer runs**, because the
pipeline alternates between two engines with very different requirements.

---

## 1. The shape of the problem

```
  ┌─────────────────────────┐          ┌──────────────────────────┐
  │   MANAGED SPARK          │          │   WRITER HOST            │
  │   (Databricks/Synapse)   │          │   (VM, container, pod)   │
  │                          │          │                          │
  │  • profile               │          │  • scan                  │
  │  • resolve  ─────────────┼──┐   ┌───┼─ • load-nodes            │
  │                          │  │   │   │  • load-rels             │
  │  needs: storage          │  │   │   │  • verify / finalize     │
  │  does NOT need Neo4j     │  │   │   │                          │
  └─────────────────────────┘  │   │   │  needs: Neo4j + storage  │
                                ▼   │   │  + durable local disk    │
                      ┌──────────────────┐└──────────────────────────┘
                      │  SHARED STORAGE  │
                      │  ABFS/S3/DBFS    │
                      └──────────────────┘
```

Three requirements fall out of this, and the third is the one people miss:

1. **Spark needs storage access, not database access.** It never connects to Neo4j. If
   your cluster has no route to the database, that is correct.
2. **The writer needs Neo4j access and storage access.** Put it close to the database.
3. **The writer needs durable local disk.** Its SQLite control database and id map are
   what make a run resumable. On an ephemeral container they must sit on a persistent
   volume, or a rescheduled pod loses the ability to resume safely.

---

## 2. Storage layout

Everything crossing the boundary goes on shared storage. One directory, two writers:

```
abfss://data@acct.dfs.core.windows.net/dlt/
├── dlt.toml                  config — read by BOTH halves
├── model.json                data model — read by BOTH halves
├── data/                     input JSONL
│   ├── patient/*.jsonl
│   └── ...
└── state/
    ├── idmap.tsv             writer writes, Spark reads
    ├── idmap.generation      staleness token (see README §6)
    └── resolved/             Spark writes, writer reads
        ├── manifest.json
        └── <REL_TYPE>/wave=<n>/part=<k>/*.parquet
```

`dlt.toml` uses paths relative to its own location, so the same file works on a laptop
and on a cluster with no edits — only the directory it lives in changes.

### Supported schemes

Anything with a Hadoop FileSystem implementation on the cluster classpath:

| Platform | Scheme |
|---|---|
| Azure (ADLS Gen2) | `abfss://container@account.dfs.core.windows.net/path` |
| Databricks | `dbfs:/...`, Unity Catalog volumes `/Volumes/cat/schema/vol/...`, or `abfss://` |
| AWS | `s3a://bucket/path` |
| GCP | `gs://bucket/path` |
| HDFS | `hdfs://nn/path` |

No code changes and no extra Python packages — `dlt_spark/fsio.py` uses the same
FileSystem API Spark itself uses.

---

## 3. Databricks

### Install

Upload `dist/dlt_spark.zip` and `dist/main.py` to a workspace folder or volume.

```bash
databricks fs cp spark/dist/dlt_spark.zip dbfs:/FileStore/dlt/dlt_spark.zip
databricks fs cp spark/dist/main.py       dbfs:/FileStore/dlt/main.py
```

### Run as a job task

```json
{
  "task_key": "resolve",
  "spark_python_task": {
    "python_file": "dbfs:/FileStore/dlt/main.py",
    "parameters": [
      "--config", "abfss://data@acct.dfs.core.windows.net/dlt/dlt.toml",
      "resolve"
    ]
  },
  "libraries": [{ "whl": "dbfs:/FileStore/dlt/dlt_spark.zip" }],
  "new_cluster": {
    "spark_version": "15.4.x-scala2.12",
    "node_type_id": "Standard_D8ds_v5",
    "num_workers": 8,
    "spark_conf": { "spark.sql.shuffle.partitions": "2000" }
  }
}
```

Do not pass `--master`; Databricks sets it.

### Runtime version — check this

`tomllib` is stdlib only from **Python 3.11**:

| DBR | Python | Action |
|---|---|---|
| 16.x | 3.12 | fine |
| 15.4 LTS | 3.11 | fine |
| 14.3 LTS and older | 3.10 | add `tomli` as a cluster library |

The code falls back to `tomli` automatically and fails with a clear message if neither
is present.

### Notebook alternative

```python
%pip install /dbfs/FileStore/dlt/dlt_spark.zip
from dlt_spark import config as cfgmod, resolve as resmod
cfg, model, base = cfgmod.load("abfss://data@acct.dfs.core.windows.net/dlt/dlt.toml", spark)
resmod.resolve(spark, cfg, model, base, base + "/state/resolved")
```

`spark` is already defined in a notebook, so pass it explicitly — it is what reaches
remote storage.

---

## 3b. Where the Rust writer fits on Databricks

Spark does scan/profile/resolve. The writer still has to run somewhere, and Databricks
gives you three options. They differ mainly in whether the cluster can reach Neo4j and
whether you can tolerate ephemeral disk.

### Pattern A — writer outside Databricks (recommended)

Databricks never touches Neo4j. The writer runs on a VM, Azure Container Instance, or
AKS/EKS pod sitting next to the database, with the storage account mounted.

```
Databricks Workflow / ADF pipeline
 ├── [Databricks]  main.py ... profile          (optional)
 ├── [Databricks]  main.py ... resolve          → abfss://.../state/resolved
 ├── [external]    dlt import-resolved --input /mnt/dlt/state/resolved
 ├── [external]    dlt load-rels
 └── [external]    dlt verify && dlt finalize --create-indexes
```

Why this is the default: durable disk for the control database, a sensible network
position, no cluster-sizing waste on a job that is bounded by one database, and no
Neo4j credentials anywhere near the Spark cluster.

In ADF the external steps are a Web/Custom activity against Azure Container Instances
or Batch. In Databricks Workflows they need an outside trigger, since Workflows only
schedules work *on* the cluster.

### Pattern B — writer on the Databricks driver node

Viable, and the ephemeral-disk problem is solvable — see
[`recover_from_ledger`](#ephemeral-disk-and-recover_from_ledger) below. Two hard
prerequisites:

1. **Network route to Neo4j.** A standard Databricks workspace runs in Databricks' own
   VPC/VNet with no path to a private database. You need VNet injection (Azure) or a
   customer-managed VPC (AWS), plus peering or a private endpoint to Neo4j. If you
   cannot arrange that, Pattern B is off the table.
2. **A Linux binary for the cluster's architecture.** Build on Linux or cross-compile;
   a macOS build will not run.

```bash
# Build for the cluster (x86_64; use aarch64-unknown-linux-gnu for Graviton)
docker run --rm -v "$PWD/rust":/w -w /w rust:1-bookworm   cargo build --release --target x86_64-unknown-linux-gnu

databricks fs cp rust/target/x86_64-unknown-linux-gnu/release/dlt   dbfs:/FileStore/dlt/dlt-linux-x86_64
```

Run it from a Python task or notebook. Copy to local disk first — the binary cannot be
executed from a FUSE mount:

```python
import subprocess, os, shutil
shutil.copy("/dbfs/FileStore/dlt/dlt-linux-x86_64", "/local_disk0/dlt")
os.chmod("/local_disk0/dlt", 0o755)

env = dict(os.environ, NEO4J_AUTH=dbutils.secrets.get("neo4j", "auth"))
subprocess.run(
    ["/local_disk0/dlt", "--config", "/dbfs/FileStore/dlt/dlt.toml", "load-nodes"],
    env=env, check=True,
)
```

Note the asymmetry: the config can be read over FUSE, but `storage.control_db` must be
a **local** path (`/local_disk0/...`). SQLite needs POSIX locking and real fsync, and
DBFS/Volumes FUSE mounts provide neither.

### Pattern C — Databricks as orchestrator only

Databricks Workflows sequences the job; every step, Spark and writer alike, runs
elsewhere. Sensible if Databricks is already your scheduler but your data platform is
not Spark-centric.

### Ephemeral disk and `recover_from_ledger`

Pattern B's real problem is not the binary, it is state. The writer's SQLite control
database and id map live on `/local_disk0`, which disappears when the cluster
terminates. Normally that is unsafe: a re-run sees every batch as `PENDING`, never
consults the ledger, and **replays the entire load**.

```toml
[safety]
recover_from_ledger = true     # ephemeral compute
```

With this on:

- markers are never swept, so the ledger is a *complete* record of the run
- node markers always carry their ids, so the id map is rebuildable from Neo4j alone
- **every** batch checks the ledger before writing, not only indeterminate ones

**Verified:** a load was interrupted, the entire local state directory deleted, and the
job re-run on an empty disk. All 237,943 mappings were recovered from the ledger, the id
map rebuilt itself in full, and the node count stayed at exactly 237,943 — no
duplicates.

The costs are real and worth weighing: one index seek per batch, and a ledger that grows
with the run instead of staying proportional to in-flight work (~8 GB per 10⁹ nodes,
reclaimed by `dlt finalize`). **Leave it off when the writer has durable disk** — in
Pattern A it is pure overhead.

### Quick comparison

| | A: external writer | B: on the driver | C: orchestrator only |
|---|---|---|---|
| Neo4j network setup | normal | **VNet injection required** | normal |
| Durable control DB | yes | no — needs `recover_from_ledger` | yes |
| Ledger overhead | minimal | +8 GB/10⁹ nodes, +1 seek/batch | minimal |
| Credentials on cluster | no | yes (via secrets) | no |
| Operational pieces | 2 | 1 | 2 |

---

## 4. Azure Synapse / HDInsight / EMR / Dataproc / YARN / Kubernetes

All the same `spark-submit` shape:

```bash
spark-submit \
  --master yarn --deploy-mode cluster \
  --py-files abfss://data@acct.dfs.core.windows.net/dlt/dlt_spark.zip \
  --conf spark.sql.shuffle.partitions=2000 \
  --conf spark.executor.memory=16g \
  --conf spark.executor.cores=4 \
  --num-executors 40 \
  abfss://data@acct.dfs.core.windows.net/dlt/main.py \
  --config abfss://data@acct.dfs.core.windows.net/dlt/dlt.toml \
  resolve
```

On Kubernetes add `--master k8s://https://...` and an image with PySpark; the zip still
ships via `--py-files`.

### Sizing

`spark.sql.shuffle.partitions` is the one that matters — it governs the join shuffle.
Start around `4 × total executor cores` and raise it if tasks spill. The default of 200
is far too low for billions of rows.

---

## 5. Where to run the writer

Four options, best first.

### A. VM or container near Neo4j (recommended)

The writer is a single static binary. Put it on a host with low-latency access to the
database and the shared storage mounted:

| Platform | Mount |
|---|---|
| Azure | `blobfuse2` for ADLS Gen2 |
| AWS | `mount-s3` or `s3fs` |
| GCP | `gcsfuse` |

```bash
blobfuse2 mount /mnt/dlt --config-file blobfuse.yaml
export NEO4J_AUTH='neo4j:...'
dlt --config /mnt/dlt/dlt.toml load-nodes
```

Keep `state/control.sqlite` on **local disk**, not the mount — it is written
transactionally and object-storage mounts do not give the semantics SQLite needs. Point
`storage.control_db` at a local path and leave only `id_map` and `resolved_dir` on the
mount.

### B. Kubernetes job with a persistent volume

Same idea, with the control database on a PVC so a rescheduled pod can resume. Give the
job a long `activeDeadlineSeconds` — loads run for hours — and do not set a restart
policy that races the loader's own retry logic.

### C. On the Databricks driver node

Possible — upload the binary and `%sh` it — but the driver is ephemeral, local disk
vanishes with the cluster, and the control database goes with it. Acceptable for a
one-shot load you are willing to restart from scratch; not for a long resumable run.

### D. Copy instead of mount

If mounting is not available, sync the directories between steps with `azcopy`,
`aws s3 sync` or `gsutil rsync`. More moving parts, but it works and it is easy to
reason about.

> **Known gap:** the writer reads local filesystem paths only. Native object-store
> support (reading `abfss://` Parquet directly via the `object_store` crate) is not
> implemented, which is why A/B/D exist. It is a contained change if mounting proves
> awkward.

---

## 6. Orchestration

The pipeline alternates engines, so something must sequence it. Every step is
independently restartable, and re-running a completed step is safe.

| Step | Where | Command |
|---|---|---|
| 1 | writer | `dlt scan` |
| 2 | writer | `dlt load-nodes` |
| 3 | Spark | `main.py ... profile` *(optional)* |
| 4 | Spark | `main.py ... resolve` |
| 5 | writer | `dlt import-resolved --input <resolved>` |
| 6 | writer | `dlt load-rels` |
| 7 | writer | `dlt verify` then `dlt finalize --create-indexes` |

**Step 4 must follow step 2.** Resolve joins against the id map that `load-nodes`
produces. Reloading nodes invalidates any existing resolved output — the generation
token catches this and refuses the import rather than writing wrong data.

Typical wiring:

- **Azure Data Factory / Synapse Pipelines** — Databricks/Synapse activities for Spark
  steps, a Web or Custom activity (Azure Container Instances, Batch) for writer steps.
- **Databricks Workflows** — `spark_python_task` for Spark steps; writer steps need an
  external trigger, since they do not run on the cluster.
- **Airflow** — `DatabricksSubmitRunOperator` / `SparkSubmitOperator` alongside
  `KubernetesPodOperator` or `SSHOperator` for the writer.
- **A shell script.** Entirely reasonable. The steps are coarse and restartable.

---

## 7. Networking and credentials

| Component | Needs | Does not need |
|---|---|---|
| Spark cluster | shared storage | **Neo4j access, Neo4j credentials, any Neo4j driver** |
| Writer host | Neo4j (Bolt 7687), shared storage, local disk | cluster access |

This is a security benefit of the boundary rule worth stating explicitly: the Spark
cluster never holds database credentials and never needs a network path to Neo4j.

The writer takes credentials from the `NEO4J_AUTH` environment variable
(`user:password`) — wire it to Key Vault, Secrets Manager, or a Kubernetes secret.
Never put them in `dlt.toml`, which lives on shared storage.

---

## 8. Before you move to a cluster — is it worth it?

Measured locally: **877,483 relationships resolved in 1 s all-Rust versus 95 s on
Spark.** At small and moderate scale Spark is pure overhead — JVM startup, shuffle
scheduling, task dispatch — against a single process that holds the map in memory and
streams.

Spark earns its place when **the id map no longer fits in one machine's memory**, around
the 1B-node mark (`../PLAN.md` §5, `large` tier). Below that, run the all-Rust path and
skip this document entirely.

A useful intermediate: run the writer on one large VM and keep everything local until
profiling shows the resolve join is the bottleneck. The Parquet handoff contract is the
same either way, so moving to a cluster later is a deployment change, not a rewrite.

---

## 9. Checklist

- [ ] `dlt.toml` and `model.json` on shared storage, alongside the data they reference
- [ ] Input paths in the config use the cluster's scheme (`abfss://`, `s3a://`, …)
- [ ] Cluster has credentials for that storage (managed identity, instance profile, …)
- [ ] Python 3.11+ on the cluster, or `tomli` installed
- [ ] `spark.sql.shuffle.partitions` raised well above 200
- [ ] Writer host can reach Neo4j on 7687
- [ ] `storage.control_db` on **local disk**, not an object-storage mount
- [ ] `NEO4J_AUTH` from a secret store, not the config file
- [ ] `unavailable_window` long enough to cover a server restart (default 30 m)
- [ ] Orchestrator keeps step 4 after step 2
- [ ] `dlt doctor` run once from the writer host before the first load
