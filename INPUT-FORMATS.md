# Input formats

What ETL has to produce, and how that changes with the shape of the model.

There are two formats. Which one a label uses is a property of the **model**, not a
preference: a directly-connected model can be expressed as flat rows, and a timeline
cannot — not completely, and not at all on an incremental feed.

| | [Direct](#format-a--direct) | [Chain](#format-b--chain) |
|---|---|---|
| fits | entities joined by stated foreign keys | timelines, journeys, event streams |
| reference model | Customer / ProductGroup | patient encounters; Customer → Day → Event |
| ETL emits | node rows **and** relationship rows | node rows only |
| loader derives | nothing | `NEXT`, the head pointer, the tail pointer |
| incremental | works with the same rows | **requires** this format |

Terminology: **initial load** (*Day 0*) is the first bulk load into an empty or
unrelated graph. **Incremental load** (*Day 1*) is every load after it. Both terms appear
throughout; they mean the same thing.

---

## Format A — direct

Every relationship is stated by ETL because ETL knows both endpoints.

```jsonl
// customer/*.jsonl
{"nodeKey":"C-CUST0001","label":"Customer","properties":{"custId":"CUST0001","region":"EU"}}
// rel_for_product_group/*.jsonl
{"startNode":"S-0001","endNode":"PG-07","type":"FOR_PRODUCT_GROUP","properties":{}}
```

```toml
[[nodes]]
label              = "Customer"
files              = ["customer/*.jsonl"]
pk_field           = "custId"
surrogate_template = "C-{custId}"

[[relationships]]
type  = "FOR_PRODUCT_GROUP"
files = ["rel_for_product_group/*.jsonl"]
```

Nothing about this changes between an initial and an incremental load. Reference model 1
(Customer → Summary → ProductGroup) is entirely Format A, which is why it has been the
straightforward one throughout.

---

## Format B — chain

A chain is an ordered sequence of temporal nodes within one owner:

```
(Patient)-[:FIRST_ENCOUNTER]->(E1)-[:NEXT]->(E2)-[:NEXT]->(E3)<-[:LAST_ENCOUNTER]-(Patient)
```

ETL emits **only the member nodes**, each carrying its owner and its position:

```jsonl
{"nodeKey":"E-0000042-003","label":"Encounter","ownerKey":"P-MRN00042",
 "properties":{"seq":3,"lengthOfStay":4}}
```

```toml
[[nodes]]
label       = "Encounter"
files       = ["encounter/*.jsonl"]
owner_field = "ownerKey"

[nodes.chain]
order_by = "seq"              # position within the owner; number or timestamp
next     = "NEXT"             # the spine
first    = "FIRST_ENCOUNTER"  # stable head pointer, optional
latest   = "LAST_ENCOUNTER"   # moving tail pointer, required when incremental
```

No `rel_next`, `rel_first_encounter` or `rel_last_encounter` files. The loader derives
all three.

### Why this is not a convenience

On an initial load, emitting the three relationship types yourself works and the chain
format merely saves ~30% of the feed volume. On an incremental load, emitting them is
**impossible**:

- **`NEXT` from the existing tail to the first arriving node.** The tail is an unindexed
  temporal node. ETL has never seen it, the database will not be asked for it (unindexed
  labels are not looked up — see [`rust/README.md`](rust/README.md)), and adding an index
  to make it findable costs more than the entire load.
- **The tail pointer is not additive.** Extending a chain must *delete* the old
  `LAST_ENCOUNTER` edge and create a new one. A feed is a list of things to create; it
  cannot express a deletion.

The loader can do both because it approaches from the other side: the owner **is**
indexed and already resolved to an elementId, so one hop finds the tail.

```cypher
MATCH (o) WHERE elementId(o) = row.o          -- owner, already resolved
OPTIONAL MATCH (o)-[old:LAST_ENCOUNTER]->(prev)   -- the tail, in one hop
FOREACH (p IN CASE WHEN prev IS NULL OR prev = h THEN [] ELSE [prev] END |
  CREATE (p)-[:NEXT]->(h))                    -- link the arriving head on
DELETE old
CREATE (o)-[:LAST_ENCOUNTER]->(t)             -- pointer moves to the new tail
```

`prev IS NULL` means the chain starts here, so the head pointer is created instead.
Batches are grouped by owner, so this runs inside the owner's own transaction: the
pointer move is atomic with the append and cannot interleave with another owner's.

### The rules that follow

| | |
|---|---|
| `order_by` must be present on every member row | a member with no position cannot be placed, and guessing silently reorders a timeline. This is an error, not a warning |
| the owner label must be *locatable* | indexed, or anchored from its own owner. It is what the whole scheme hangs from, so an unresolvable owner is an error — its members are already committed and would be orphaned |
| the owner surrogate must be recoverable | an owner arrives as a bare surrogate with no property row, so `surrogate_template` must yield something searchable: `surrogate_template = "C-{custId}"` with `pk_field = "custId"`, or `store_key = true` with `pk_field = "nodeKey"` |
| `latest` is required once incremental is on | without it there is no route to the existing tail, and a second disconnected chain would be started |
| the feed carries only new members | unindexed labels are not deduplicated. Re-feeding duplicates them |

---

## Two-level chains, and the anchoring temporal node

Reference model 3 is `Customer → Day → Event`: days chained per customer, events chained
per day. It is Format B twice, plus one role that neither of the other models needs.

`Day` is still a **temporal** node. There is one per customer per period and the count
grows for as long as the system runs — at 100M customers that is **36.5 billion `Day`
nodes for a single year of history**, so indexing it is not a 1% overhead, it is an index
larger than most people's entire graph.

But unlike `Event`, `Day` **must be checked**: events arrive for a day that is already
there. That makes it a third thing, distinct from both the indexed context labels and the
pure temporal ones:

| | pure temporal | anchoring temporal |
|---|---|---|
| example | `Event`, `Encounter` | `Day` |
| indexed | no | no |
| checked for existence | **no** — always new | **yes** |
| found by | nothing | traversing the owner's `LATEST` pointer |

It is found the same way the chain finds its own tail — one hop from the indexed owner:

```toml
[[nodes]]
label              = "Day"
owner_field        = "ownerKey"
surrogate_template = "D-{custId}-{date}"   # rebuildable from the node's own properties

[nodes.locate]
strategy = "anchor"
via      = "LATEST_DAY"    # the owner's pointer
window   = 0               # 0 = the chain tail only
```

The located node's surrogate is rebuilt from its stored properties and compared with the
feed key, so **a `Day` is reused only when it carries the same information** — otherwise
it is a new period and a new node. That is also why `surrogate_template` must be
renderable from properties the node actually has: `"D-{custId}-{date}"` works,
`"D-0000-004"` built from positional counters cannot be reconstructed and every located
node would be silently discarded.

### Anchoring is a claim about the feed, not the model

`window` is how far back along the chain to look. `0` is correct only if the feed always
targets the newest period.

| feed behaviour | setting |
|---|---|
| strictly in order | `window = 0` |
| up to *n* periods late | `window >= n` |
| can touch arbitrary history (backfill, corrections) | **cannot anchor** — index the label, or run backfill as a separate job |

Too small a window does not fail: late data quietly creates a second parent for a period
that already exists. Declare the arrival pattern in the model
(`consumption.arrival`) so it can be checked rather than assumed — see the agent's
[model-rationale](../NeoModelAgent/reference/model-rationale.md) and
`validate_model.py` rules A1/A2.

A re-fed member that already exists is handled: the spine edge is MERGEd rather than
created when both endpoints pre-date the run, and the tail is never linked to itself.

## Measured

Reference model 2 (patient journeys), local Neo4j 2026.09.0:

| | initial load | incremental |
|---|---|---|
| feed | 20 patients, 42 encounters | 3,100 patients, 13,789 new encounters |
| relationship rows ETL produced | 0 for the chain | 0 for the chain |
| derived | 22 `NEXT`, 20 anchors | 10,695 `NEXT`, 3,094 anchors |
| dangling | 0 | **0** (was 14 before chains were derived) |

Result: 3,100 chains, every one with exactly one head pointer and one tail pointer, all
13,831 encounters in a chain, 0 out-of-order edges. The 20 patients loaded initially had
their chains *extended* — `P-0000000` runs unbroken `seq 0→5` across the two loads.

Reference model 3 (Customer → Day → Event):

| | initial load | incremental |
|---|---|---|
| feed | 50 customers, 250 days, 2,500 events | 50 days (10 pre-existing), 430 events |
| relationship rows in the feed | **0** | **0** |
| indexes on `Day` | **0** | **0** |
| derived | 2,450 edges, 300 anchors | 410 edges, 70 anchors |

Run with no index on `Day` at all — it is located by `LATEST_DAY` from the indexed
`Customer`:

```
INFO  Day: 20 of 50 referenced keys located via LATEST_DAY from its owner (no index)
```

Result: 50 day-chains holding all 290 days, 290 event-chains holding all 2,930 events,
every `(customer, date)` pair appearing exactly once, the 10 re-fed days **reused** rather
than duplicated (13 events each: 10 initial + 3 new), 0 self-loops, 0 duplicate edges,
0 out-of-order edges.

---

## Choosing

```
Is the relationship stated by a foreign key ETL already has?
  yes -> Format A.
  no, it is positional (next / previous / first / latest within a parent)
      -> Format B. Emit owner + order, derive the rest.
         Is the parent itself a chain member?
           yes -> it is an ANCHORING TEMPORAL node. Do not index it.
                  Locate it with [nodes.locate] via the owner's LATEST pointer,
                  and declare how late the feed can be.
```

Mixing is normal and expected: model 2 uses Format B for the encounter chain and Format A
for `HAS_DIAGNOSIS` and `HAS_PROVIDER` in the same run.
