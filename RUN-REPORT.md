# Implementation run report — 2026-12-29

Build-and-test session for the Day-0 vertical slice of [`PLAN.md`](PLAN.md).
Written for review: every claim below has the command and output that produced it.

Companions: [`DECISIONS.md`](DECISIONS.md) for *why* each choice was made,
[`rust/README.md`](rust/README.md) for build and usage,
the verbatim session transcript (kept outside the repository; it contains
credentials and third-party schema).

---

## 1. What to review, in priority order

1. **The exactly-once protocol** (`rust/src/nodes.rs`, `rust/src/rels.rs`, `PLAN.md` §4).
   This is the only part where a bug corrupts data rather than just slowing things down.
   The ordering invariant in §5 below is the thing to check hardest.
2. **The ledger cost/recovery split** — ids on node markers, bare markers for
   relationships. Reached by reversing course twice (§6). Worth confirming the reasoning
   holds at your scale.
3. **The per-label index policy** (§4.8). Driven by measured data: a 16x load penalty
   from two indexes, and ~99% of nodes needing none. `finalize` now creates only the
   indexes that are wanted.
4. Everything else is mechanical.

---

## 2. Environment

| | |
|---|---|
| Toolchain | rustc 1.101.0 (installed via rustup during this session, user-local) |
| Target | aarch64-apple-darwin, 16 cores |
| Neo4j | **2026.09.0 Enterprise**, local, database `rstest` |
| Driver | `neo4rs` 0.8.1 (Bolt) |
| Other deps | tokio, rusqlite (bundled), clap, serde, serde_json, toml, blake3, glob, tracing |

### Two macOS quirks that will recur

- **`~/Documents` is TCC-restricted.** `cargo` and `python3` cannot `getcwd()` there and
  fail with `Operation not permitted`. Every build in this session ran as
  `cd /tmp && cargo build --manifest-path <abs path>`.
- **Xcode license not accepted**, so the default toolchain's linker fails.
  `DEVELOPER_DIR=/Library/Developer/CommandLineTools` avoids it with no sudo.
  Permanent fix if wanted: `sudo xcodebuild -license`.

---

## 3. What was built

3,243 lines of Rust across 15 modules.

| Module | Lines | Role |
|---|---|---|
| `neo.rs` | 443 | Bolt access, JSON→PackStream, ledger protocol |
| `config.rs` | 326 | `dlt.toml` |
| `nodes.rs` | 326 | node load + exactly-once recovery |
| `datagen.rs` | 311 | synthetic patient-journey generator |
| `doctor.rs` | 273 | M0 gate validation |
| `resolve.rs` | 257 | key→elementId join, partition, sort |
| `control.rs` | 225 | SQLite batch state machine, content-addressed ids |
| `rels.rs` | 214 | relationship load, wave by wave |
| `scan.rs` | 165 | byte-range chunking |
| `main.rs` | 141 | CLI |
| `planner.rs` | 133 | wave/partition planning from the model |
| `verify.rs` | 125 | count reconciliation, finalize, reset |
| `model.rs` | 115 | `model.json`, ownership resolution |
| `idmap.rs` | 102 | `IdResolver` trait + in-memory/TSV impl |
| `sweeper.rs` | 87 | background ledger-marker deletion |

Commands: `gen`, `doctor`, `plan`, `scan`, `load-nodes`, `resolve`, `load-rels`, `load`,
`resume`, `verify`, `finalize`, `reset`.

---

## 4. Test evidence

Test dataset: 25,000 patients → **237,943 nodes + 877,483 relationships**, generated with
a fixed seed so it reproduces. Deliberately includes a skewed diagnosis distribution and
1-in-5 patients missing `riskScore`.

### 4.1 M0 gates — `dlt doctor`

```
[INFO] server version                     2026.09.0 (enterprise)
[INFO] pre-existing indexes               2 found — CREATE will maintain them during the load
       diagnosis_code on Diagnosis(code) [RANGE, enforces constraint diagnosis_code]
       patient_mrn on Patient(mrn) [RANGE]
[PASS] elementId() round-trip             lookup by elementId returns the right node
[INFO] id() availability                  available (deprecated) — i64 ids viable, 8 bytes/node
[PASS] collect() preserves UNWIND order   ledger may store ids only (8 bytes/node)
[PASS] failed batch leaves no ledger node ledger nodes after a deliberate failure: 0
[PASS] committed batch is visible in ledger marker presence is the commit signal
[PASS] ledger marker can be swept         ledger stays proportional to in-flight batches
[PASS] concurrent disjoint writes succeed owner-grouped partitions should never contend

6 passed, 0 failed, 3 informational
```

**`id()` is still available in 2026.09.** The plan treated its removal as a live risk;
it is not. The id map can store 8-byte integers rather than ~40-byte elementId strings —
~8 GB vs ~40 GB at 10⁹ nodes. *The slice still stores strings*; switching is an
optimisation, not a fix. Noted as a known gap.

### 4.2 Throughput

Clean run, default settings (`node_workers=8`, `rel_workers=4`):

| Phase | Time | Rate |
|---|---|---|
| scan | <1 s | |
| load-nodes | 1 s | ~238k nodes/s |
| resolve | 1 s | 877,483 rows, 0 dangling |
| load-rels | 7 s | ~125k rels/s |
| **total** | **9 s** | |

**Not a benchmark.** One laptop, loader and server sharing 16 cores, small batches, modest
worker counts. It establishes the pipeline works at this shape, not where the ceiling is.
With the two pre-existing indexes in place it was 10 s rather than 9 s.

### 4.3 Wave planning — derived from `model.json`, no database needed

```
wave 1: owned — grouped by owner, co-scheduled, zero contention
  FIRST_ENCOUNTER    partition_by=owner partitions=16   both endpoints owned by Patient
  LAST_ENCOUNTER     partition_by=owner partitions=16   both endpoints owned by Patient
  NEXT               partition_by=owner partitions=16   both endpoints owned by Patient

wave 2: shared-facing — partitioned by dimension side
  HAS_DIAGNOSIS      partition_by=end partitions=16   shared dimension Diagnosis
  HAS_PROVIDER       partition_by=end partitions=16   shared dimension Provider
```

Matches the Model-2 analysis in `PLAN.md` §7 exactly: owned spine in one wave,
dimension-facing types in the next.

### 4.4 Exactly-once — relationship phase, real `SIGKILL`

```
after kill:   COMMITTED 606 | INFLIGHT 3 | PENDING 308

  b5625077  marker=1 -> committed: recover, do not replay
  c57b2fe2  marker=0 -> not committed: safe to replay
  58fe6560  marker=1 -> committed: recover, do not replay

resume:  batch 58fe6560 already committed; recovered from ledger
         batch b5625077 already committed; recovered from ledger
         rels: 311 batches committed, 0 failed
verify:  all counts reconcile
```

Both branches of the recovery path exercised in one crash.

### 4.5 Exactly-once — node phase, the case that actually needs the id array

```
after kill:   COMMITTED 326 | INFLIGHT 1 | PENDING 865
              markers outstanding: 327
              id map entries:      65,060
              nodes in database:   65,260     <- 200 nodes committed, mapping not recorded

resume:  recovered committed batch a7c3cb87 (200 nodes) from ledger
         nodes: 866/866 chunks committed, 0 failed, id map holds 237943 keys
         nodes in database: 237943   (expected exactly 237943)
```

This is the lost-response case. The surrogate is not written to the graph, so without the
marker's id array those 200 nodes would be unreachable and the mapping unrecoverable.

### 4.6 Ledger residency

Sampled once per second during a 915-batch relationship load, `ledger_sweep_every = 200`:

```
t+4s 28   t+5s 31   t+6s 158   t+7s 93   t+8s 43   t+9s 188   t+10s 108   t+11s 0
```

Resident markers stay bounded by in-flight work rather than accumulating to 915.
`finalize` after a clean run removed **0** — sweeping had already handled everything.

### 4.7 Structural validation

```
chain heads with an inbound NEXT     0        FIRST_ENCOUNTER really is the head
chain tails with an outbound NEXT    0        LAST_ENCOUNTER really is the tail
patients with riskScore         20,000        absent (not null) on the other 5,000
diagnosis degree          55,309 … 3,525      15x skew the scheduler absorbed
surrogate nodeKey on nodes           0        of 25,000 — kept out of the graph
real PK (mrn) on nodes          25,000        indexed and queryable
distinct diagnosis codes            60        uniqueness constraint held through the load
```

### 4.8 Selective index creation

The index decision is per-label, because the need for one is per-label. Driven by the
`indexed` flag in `model.json`, derived by default from ownership — a label with an
`owner` is temporal and is not indexed.

```
$ dlt finalize
not indexing Encounter (temporal/owned — reached via their context node, never looked up directly)

indexes that `dlt finalize --create-indexes` would create:
  CREATE INDEX FOR (n:Patient) ON (n.mrn)
  CREATE INDEX FOR (n:Diagnosis) ON (n.code)
  CREATE INDEX FOR (n:Provider) ON (n.name)

$ dlt finalize --create-indexes
creating index on Patient(mrn)
creating index on Diagnosis(code)
creating index on Provider(name)
finalize: 3 index(es) online
```

`Encounter` is skipped — 212,858 of 237,943 nodes, ~90% of this dataset. On the real
shape (temporal:context ≈ 100:1) it is ~99%.

The justification is empirical, supplied by the user: **1B nodes with 4 properties loaded
in 30 minutes on 24 threads; the same load with 2 indexes already present took 8 hours.**
A 16x penalty. Dry-run by default; `--create-indexes` to apply.

---

## 5. The ordering invariant — the thing to review hardest

Everything in §4.4 and §4.5 depends on this sequence, per batch:

```
1. local store: state = INFLIGHT          (fsynced BEFORE the request is sent)
2. Neo4j: CREATE data + CREATE marker     (one transaction)
3. local store: write ids, flush          (durable)
4. local store: state = COMMITTED         (durable)
5. Neo4j: delete marker                   (swept in bulk, best-effort)
```

Two inferences depend on it:

- **1 before 2** — there is no window where a batch is in flight but unrecorded.
- **4 before 5** — for a batch the local store does not consider committed, marker-absent
  unambiguously means "did not commit". If a marker could be deleted before the local
  `COMMITTED` record is durable, marker-absent would be ambiguous and `CREATE` would
  duplicate.

Step 5 is best-effort; correctness never depends on it, only storage does. A crash
mid-sweep leaves stragglers that `finalize` removes.

**Known limitation:** the local store is a single point of failure. If `control.sqlite`
and the id map are lost while data is in Neo4j, there is no recovery — a re-run replays
and duplicates. They belong on durable storage.

---

## 6. Three corrections that changed the design

### 6.1 The surrogate key — a fix that was itself wrong

Testing showed `nodeKey` was never written to the graph. That was "fixed" by storing it,
justified by `PLAN.md` §9's *create a key index after the load*.

**The justification was wrong.** `nodeKey` is an ETL-generated load surrogate; the real
primary key is inside `properties` and was already being stored. The index belongs on the
real key. Reverted: `store_key` defaults off, and `pk_field` names the real key.

### 6.2 Pre-existing indexes are legitimate

Some labels already carry an application index or uniqueness constraint before Day 0.
`CREATE` then maintains them as it writes, and a uniqueness constraint can reject a whole
batch. `doctor` and the node phase now list what exists at startup. Verified against a
real index and a real constraint (§4.1, §4.7).

### 6.3 The ledger — reversed twice, which is worth reading

- **Original:** ledger nodes kept for the whole run, each carrying its id array. At 1B
  nodes + 5B rels that is ~240 GB accumulating in Neo4j. Correctly objected to.
- **Overcorrection:** dropped the array entirely, making marker *presence* the commit
  signal. Fine for relationships, but it strands node batches whose response was lost. A
  natural-primary-key repair path was built to cover that — ~200 lines, dependent on
  `pk_field` being configured *and* indexed, useless for labels with no natural key.
- **Settled:** the real fix is that the marker is **short-lived**. Sweeping it bounds
  resident size to in-flight work (§4.6), which turns the array from 240 GB of
  accumulation into ~9% transient write amplification, freed in seconds. Cheap enough to
  keep where it earns its place: **ids on node markers** (every batch self-recovering, no
  PK dependency), **bare markers for relationships** (nothing to rebuild, larger dataset).

The repair path was deleted rather than shipped as unused complexity.

---

## 7. A testing mistake, recorded

An earlier version of the node recovery test was **invalid and reported a false failure**.
It wiped the id map and reset chunk state to `INFLIGHT` *after* markers had been swept —
manufacturing a state the protocol guarantees cannot occur, since sweeping only happens
after local `COMMITTED`. The loader replayed and produced 475,826 nodes instead of
237,943.

That was the protocol behaving correctly in a state reachable only by corrupting the local
store by hand. The valid test is §4.5: a real kill with markers genuinely outstanding.

Worth keeping because it is the clearest demonstration of what the ordering invariant in
§5 is actually protecting, and because the local-store-as-single-point-of-failure
limitation came out of it.

---

## 8. Implemented vs. specified

**Implemented and tested:** deterministic byte-range chunking · in-transaction ledger,
exactly-once, resume · short-lived markers + continuous sweeping · ids on node markers,
bare markers for rels · owner-grouped wave planning from `model.json` · hot-side
partitioning · consistent lock ordering · sequential-within-partition,
concurrent-across · property-less relationship fast path · sparse properties
(absent ≠ null) · surrogate kept out of the graph · pre-existing index detection ·
dangling-reference policy · transient-error retry with backoff.

**Not implemented:** DuckDB id map / out-of-core join (in-memory + TSV spill instead,
behind the same `IdResolver` trait) · Parquet intermediate (JSONL, kept inspectable) ·
streaming JSON→PackStream transcode (builds a `serde_json::Value` first) · AIMD adaptive
concurrency · supernode lanes · `profile` / `advise` / `explain-run` · Day-1 incremental.

Everything load-bearing for *correctness* is implemented and tested. Every gap is about
scale or ergonomics.

---

## 9. Open items

1. **Day-1 surrogate↔real-key mapping — narrowed, no longer blocking.** Originally
   framed as "existing nodes can only be found by their real key". The per-label index
   policy shrinks it: temporal nodes are never looked up at all (no index, and none
   needed — a new encounter is new, and attaches by traversing from its context node's
   `LAST_` pointer). So the join is needed only for indexed context labels, ~1% of nodes.
   Supply it either by making the surrogate deterministic across runs (preferred) or by
   carrying the real key on endpoint rows for those labels.
2. **Store i64 rather than elementId strings** now that `id()` is confirmed available
   (~5× smaller id map).
3. **Which scale tiers must ship** — `small`/`medium` share a code path; `large` is a
   separate `IdResolver`.
4. **Client-side batch key journal** — deliberately not built. A batch is identified by
   `(file, start_offset, end_offset)` over an immutable file, so three integers already
   reproduce the exact keys in order; writing 5,000 keys per batch would cost ~20 GB of
   journal at scale to restate that. Worth revisiting only if input immutability cannot
   be relied on.

---

## 10. Reproducing this

```bash
export PATH="$HOME/.cargo/bin:$PATH"
export DEVELOPER_DIR=/Library/Developer/CommandLineTools      # macOS, see §2
cd /tmp && cargo build --release \
  --manifest-path <repo>/rust/Cargo.toml                      # macOS, see §2

cd <repo>
export NEO4J_AUTH='neo4j:<password>'
rust/target/release/dlt gen --out testrun/data \
  --patients 25000 --encounters 8 --diagnoses 60              # fixed seed, reproducible
rust/target/release/dlt --config testrun/dlt.toml doctor
rust/target/release/dlt --config testrun/dlt.toml load
rust/target/release/dlt --config testrun/dlt.toml verify
rust/target/release/dlt --config testrun/dlt.toml finalize
```

Crash test (§4.5) — note the backgrounded process must be `dlt` itself, not a compound
command, or `$!` is the subshell and the loader survives the kill:

```bash
rust/target/release/dlt --config testrun/dlt.toml load-nodes & PID=$!
sleep 3; kill -9 "$PID"
sqlite3 testrun/state/control.sqlite \
  "SELECT state,count(*) FROM chunk WHERE phase='nodes' GROUP BY 1;"
rust/target/release/dlt --config testrun/dlt.toml load-nodes   # resume
```

`reset --yes` clears the database and all local state.
