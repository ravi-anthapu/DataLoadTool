# Decision log — planning session, 2026-12-29

Record of the inputs that shaped [PLAN.md](PLAN.md), in the order they were settled.
The verbatim session transcript is deliberately not in this repository: it contains
credentials and a third party's schema.

Source brief: [pre_plan_context.md](pre_plan_context.md).

---

## Confirmed inputs

### 1. Node keys are globally unique across all labels
Guaranteed by an upstream ETL pass.

**Changed:** `id_map` is one flat table. Relationship resolution is a plain two-sided
equi-join with no label inference — which matters because relationship rows carry no
labels, so per-label uniqueness would have required deriving each endpoint's label from
the model's `startLabel`/`endLabel`, and that breaks for any type spanning multiple label
pairs. Removed an entire class of ambiguity from §6.

### 2. Model 3 — `Day` nodes are per-customer, not a shared global calendar

**Changed:** Model 3 became the plan's best case. The whole subtree under a customer is
private to it, so union-find over the day chain gives one component per customer with the
event chains nested inside. Six relationship types co-schedule in one wave partitioned by
customer with provably zero contention.

**Also surfaced:** `Day` is therefore not a small dimension — it is customers × active
days, and `Event` is larger still. These two labels likely dominate Phase 2 wall-clock and
`id_map` size, so they lead the node queue and are what the scale tier should be sized
against.

### 3. Model 3 — `context` nodes are shared across customers

**Changed:** `HAS_CONTEXT` is a `hub-dimension` type (partition by `hash(context_id)`,
supernode lanes). It cannot join the customer wave because every `Event` appears in both,
making the node-level overlap test total. Model 3 resolves to exactly two waves, spine
first (contention-free, and it warms the event pages wave 2 reads).

### 4. No `neo4j-admin import` baseline needed
Dropped from the M0 spike.

### 5. Scale is a configuration input, not a fixed assumption

**Changed:** Added the `[scale]` block and the `IdResolver` trait with three tiers
(`small` / `medium` / `large`). `tier = "auto"` resolves from estimates but is re-checked
against actual `dlt scan` counts before Phase 2, halting rather than silently taking a
path that will thrash for hours. Tiers are presets — every knob stays overridable.

**Reframed open question:** no longer "what is your scale" but "which tiers must ship".

### 6. Relationship properties are rare; when present, uniform per type

**Changed:** Three-shape classification (`none` / `uniform` / `mixed`). The `none` case got
its own path rather than being `uniform` with zero columns — a property-less relationship
is 16 bytes of information, and a list-of-maps encoding repeats key names on every one of
5B rows. Sent as two parallel `i64` arrays it encodes near-optimally and supports ~10×
larger batches under the same byte ceiling. Most types will take this path.

`mixed` was made an alarm rather than a silent fallback: given the stated data shape,
drifting keys most likely indicate an upstream ETL problem.

### 7. Property schemas should be declared per label — but properties are optional per row

The explicit constraint: do not store or transmit placeholder values for absent
properties.

**Changed:** The `properties` block declares the set of *permitted* keys and their types,
not required ones. Verified the constraint holds at both layers — Cypher's
`SET n.k = null` does not create a property, and Parquet encodes nulls in definition
levels at about a bit per value with zero data-page bytes. JSON `null` and an absent key
are treated identically, since Neo4j cannot represent a difference.

Declaring types also resolves `Long` vs `Double` (JSON numbers are untyped) and temporal
properties (JSON cannot express them at all). Added `dlt infer-schema` to bootstrap the
block for hand-editing.

### 8. Neo4j is self-managed

**Changed:** §10 server runbook became a real deliverable — page cache, off-heap tx state,
checkpoint interval, **transaction log retention** (bulk loads generate enormous logs;
without a policy this fills the disk mid-run), and `server.bolt.thread_pool_max_size`
above total client workers. `explain-run` now ingests server-side metrics, which matters
because page cache thrash, checkpoint stalls, and genuine lock contention are
indistinguishable from the client — all three just look like rising batch latency.

Edition is not load-bearing; nothing in the plan needs an Enterprise-only feature.

---

## Corrections made during planning

### "Why are we parsing properties at all?"
A fair challenge that exposed sloppy framing. The transcode itself is unavoidable — Bolt
is binary and Cypher has no native JSON reader, so there is no path that forwards raw JSON
for the server to interpret. But the *expensive* form is avoidable: building a
`serde_json::Value` DOM per row and walking it is pure waste versus scanning once and
emitting PackStream directly. Rewrote §4 around "transcode, don't parse", recorded the two
rejected alternatives (HTTP Query API passthrough, APOC server-side parsing) with reasons,
and made the comparison an M0 gate.

### Staging node loads by label
The brief proposed loading some labels first, then parallelising within a label. Fresh-node
`CREATE` has no inter-transaction lock contention, so this is unnecessary for correctness
and a single global pool is simpler and faster. But the underlying instinct has a different
real payoff, which the plan keeps: completing a label unblocks relationship resolution for
every type touching only completed labels, so the node queue is ordered to unblock the most
downstream work soonest.

---

## Positions taken that were not asked about

**Exactly-once (brief requirement 6)** — solved by writing a `_DltBatch` ledger node
*inside the same transaction as the data*, holding the generated id array. Its existence
is exactly equivalent to "the batch committed", so an indeterminate failure resolves with
one lookup. Batches are content-addressed byte ranges and therefore deterministically
re-readable.

**SQLite vs DuckDB (brief requirement 5)** — the brief asked which. Answer: both, split by
role. These are two workloads wanting opposite engines — a batch state machine (frequent
small `UPDATE`s) versus a 10⁹-row bulk join. The reframe that drives it: resolution is not
a billion point lookups, it is one equi-join, which is hopeless on a B-tree and ideal for a
vectorized out-of-core hash join.

**The agent (brief's closing question)** — yes, but strictly offline. A runtime agent
would invalidate the exactly-once argument, which depends on reproducible batch identity;
per-batch budgets are milliseconds against seconds for an inference call; and the
decisions actually needed at runtime are what the AIMD controller already does. The LLM
writes a reviewed, version-controlled `strategy.toml` that the deterministic planner
validates and can override. "Learning" is a checked-in pattern catalog with regression
tests, not opaque weights.

---

## Still open

1. **Which scale tiers must ship.** `small`/`medium` share a code path and land in M3;
   `large` is a separate `IdResolver` and roughly two extra weeks.
2. **Schema authoring workflow.** Is `dlt infer-schema` + hand-edit right? A sample cannot
   distinguish "rare" from "absent", and inference will always guess temporal properties
   wrong as `string`.

## Highest-risk item — RETIRED, see the implementation section at the end of this file

**M0 was a hard gate on `neo4rs`.** Everything downstream assumes a Bolt driver that
sustains throughput and returns ids cheaply. Three assumptions under the recovery design
(`collect()` ordering over `UNWIND`, `elementId` seek behaviour, ledger overhead) plus two
encoding measurements need settling in week one, not week six.

---

## Implementation and M0 validation, 2026-12-29

A working Rust slice was built and run against a live **Neo4j 2026.09.0 Enterprise**
(database `rstest`). Code and full results: [`rust/`](rust/) and
[`rust/README.md`](rust/README.md).

### M0 assumptions — all confirmed

Three design-critical unknowns were resolved by measurement rather than argument:

- **`id()` still exists in 2026.09** (deprecated, not removed). The §5 sizing assumption
  holds: the id map can store 8-byte integers rather than ~40-byte elementId strings —
  roughly 8 GB versus 40 GB at 10⁹ nodes. *(The slice still stores strings; switching is
  an optimisation, not a fix.)*
- **`collect()` preserves `UNWIND` order**, so the ledger stores ids only and
  `ledger_store_keys` stays off by default.
- **Ledger atomicity holds** — a deliberately failing batch leaves neither data nor
  ledger node, which is the property the whole exactly-once argument rests on.

### Exactly-once survived a real crash

`SIGKILL` mid-load left 4 batches `INFLIGHT` with genuinely unknown fate. On resume the
ledger resolved each correctly — 2 found (recovered, not replayed), 2 absent (safely
replayed) — and final counts were exact. Both branches of the recovery path exercised in
a single crash. A separate test forcing every chunk back to `INFLIGHT` recovered all 113
batches with zero duplicates.

This is the requirement-6 design working as specified, not just as argued.

### A gap the plan missed

Testing surfaced something no amount of planning had caught: **the loader never wrote the
business key onto the nodes.** `SET n = row.props` stores only the properties object, and
the key lived exclusively in the external id map.

That breaks §9 — incremental loading calls for a key index after the bulk load, and
there is nothing to index if the key was never stored. Fixed with `store_key` (default
on) and `key_property` on each `[[nodes]]` source. Worth noting as the clearest argument
for building the slice: it was invisible on paper and obvious within one query.

### Throughput

237,943 nodes + 877,483 relationships in **9 s** end to end on a 16-core laptop
(~238k nodes/s, ~125k rels/s) with the loader and server sharing cores. Establishes the
shape works, not where the ceiling is.

### Environment notes (macOS)

- `~/Documents` is TCC-restricted: `cargo` and `python3` cannot `getcwd()` there. Run
  them from elsewhere with `--manifest-path`.
- Xcode license unaccepted breaks the default linker;
  `DEVELOPER_DIR=/Library/Developer/CommandLineTools` avoids it without sudo.

---

## Three corrections from review, 2026-12-29 (later)

### `nodeKey` is a load surrogate, not a business key

Clarified by the user: the ETL synthesises `nodeKey` to drive the load; the real primary
key lives inside `properties` and is what the application indexes.

**This reversed a change made earlier the same day.** Testing had surfaced that the key
was never written to the graph, and that was "fixed" by defaulting `store_key` to true,
justified by §9's "create a key index after the load". Wrong justification — that index
belongs on the real PK, which was already being stored. The surrogate is now kept out of
the graph (`store_key` defaults off), and `pk_field` names the real key for Day-1 use.

**Consequence flagged in §9:** relationship rows reference surrogates, but a node already
in the database can only be found by its real key. Day-1 therefore needs either a
surrogate that is deterministic across runs, or the real key carried on endpoint rows.
Unresolved — now open question 3.

### Pre-existing indexes are legitimate and must be reported

Some labels already carry an application index or uniqueness constraint before Day 0.
`CREATE` then maintains them as it writes, and a uniqueness constraint can reject a whole
batch. Both `doctor` and the node phase now list what exists at startup, so it does not
surface as unexplained slowness. Verified against a real index and a real constraint.

### The ledger: sweep the marker, keep the ids

The user objected that writing id arrays into ledger nodes creates more load on Neo4j than
the data itself at a few billion entities. Correct — but the fix turned out not to be
dropping the array.

First attempt dropped it entirely, making marker *presence* the commit signal. That works
for relationships, which have no mapping to rebuild, but strands node batches whose
response was lost. A natural-primary-key repair path was built to cover that, then
**discarded as over-engineering** when the user pushed back: ~200 lines, dependent on
`pk_field` being configured and indexed, useless for labels with no natural key.

The actual fix is that the marker is **short-lived**. Sweeping it as soon as the batch is
durable locally bounds resident ledger size to in-flight work (measured 28–188 across a
915-batch load, 0 at the end). Once transient, the array costs ~9% transient write
amplification rather than 240 GB of accumulation — cheap enough to keep where it earns
its place:

- **node markers carry ids** — every batch self-recovering, every label, no PK dependency
- **relationship markers do not** — nothing to rebuild, and rels are the larger dataset

Ordering invariant: delete the marker only *after* the local `COMMITTED` record is
durable. Otherwise marker-absent becomes ambiguous and `CREATE` duplicates.

**Verified:** `SIGKILL` during the node phase left 65,260 nodes in the database but 65,060
in the id map — one batch committed without its response recorded. Resume rebuilt the 200
missing mappings from the marker; final count exactly 237,943, no duplicates.

*A note on process:* an earlier run of this test was invalid — it wiped the id map and
reset state to INFLIGHT, manufacturing a state the protocol guarantees cannot occur
(markers are only swept after local COMMITTED). It duplicated, as the protocol says it
should in that state. The valid test is a real kill with markers genuinely outstanding.


---

## Why no indexes during the load — the measurement behind it

Supplied by the user after the implementation run, and it is the justification the plan
had been asserting without evidence:

> 1B nodes with 4 properties took **30 minutes** on 24 threads. The same billion nodes,
> with **2 indexes added before loading**, took **8 hours.**

A 16x penalty — the difference between fitting a maintenance window and not.

**The policy is per-label, not global.** Temporal nodes (encounters, transactions,
events) are only ever reached by traversing from their context node and are never looked
up individually, so they need no index ever. Context nodes (customer, product, diagnosis)
are queried directly and do. Temporal nodes typically outnumber context nodes **~100:1**,
so indexing only the context labels keeps ~99% of the volume on the fast path while still
serving every query.

**What changed as a result:**

- `indexed` flag on each label in `model.json`, derived by default from ownership (a
  label with an `owner` is temporal → not indexed), overridable per source.
- `dlt finalize --create-indexes` creates exactly the wanted indexes and reports what it
  skipped. Dry-run by default.
- **The Day-1 open question narrowed from blocking to minor.** It had been framed as
  "existing nodes can only be found by their real key". But temporal nodes are never
  looked up *at all* — a new encounter is new, and attaches by traversing from its
  context node's `LAST_` pointer. That is exactly the brief's original rule about
  skipping lookups when either endpoint is new. The surrogate/real-key join is needed
  only for the indexed ~1%.
- **It retroactively justified the settled ledger design.** The natural-primary-key
  repair path that was built and discarded would have been *impossible* for temporal
  nodes — no index to look them up through. Keeping ids on node markers is the only
  approach that works for the labels that make up the bulk of the data.
