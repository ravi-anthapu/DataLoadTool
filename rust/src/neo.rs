//! Neo4j access: connection, JSON->PackStream conversion, and the exactly-once
//! ledger protocol from ../PLAN.md §4.
//!
//! The central idea: the `_DltBatch` ledger node is created *inside the same
//! transaction as the data*, so its existence is exactly equivalent to "this batch
//! committed". An indeterminate failure is then resolved with one lookup rather
//! than a guess.

use crate::config::Config;
use anyhow::{Context, Result, anyhow};
use neo4rs::{
    BoltBoolean, BoltFloat, BoltInteger, BoltList, BoltMap, BoltNull, BoltString, BoltType,
    ConfigBuilder, Graph, query,
};
use serde_json::Value;
use std::collections::HashMap;

pub const LEDGER_LABEL: &str = "_DltBatch";

#[derive(Debug, Clone)]
pub struct IndexInfo {
    pub name: String,
    pub kind: String,
    pub entity: String,
    pub on: Vec<String>,
    pub props: Vec<String>,
    pub constraint: Option<String>,
}

impl IndexInfo {
    pub fn describe(&self) -> String {
        format!(
            "{} on {}({}) [{}{}]",
            self.name,
            self.on.join(","),
            self.props.join(","),
            self.kind,
            match &self.constraint {
                Some(c) => format!(", enforces constraint {c}"),
                None => String::new(),
            }
        )
    }
}

#[derive(Clone)]
pub struct Neo {
    pub graph: Graph,
    pub ledger: bool,
    /// Carry the generated id array on node-phase markers (see `ledger_store_ids`).
    pub store_ids: bool,
}

/// Outcome of attempting one batch. The distinction between `Failed` and
/// `Indeterminate` is the whole point: `Failed` is safe to replay, `Indeterminate`
/// must be resolved against the ledger first.
pub enum Outcome {
    Committed(Vec<String>),
    Failed(String),
    Indeterminate(String),
}

impl Neo {
    pub async fn connect(cfg: &Config) -> Result<Self> {
        let (user, pass) = cfg.neo4j.credentials()?;
        let nc = ConfigBuilder::new()
            .uri(&cfg.neo4j.uri)
            .user(&user)
            .password(&pass)
            .db(cfg.neo4j.database.clone())
            .max_connections(cfg.neo4j.max_connections)
            .build()?;
        let graph = Graph::connect(nc)
            .await
            .with_context(|| format!("connecting to {}", cfg.neo4j.uri))?;
        Ok(Self {
            graph,
            ledger: cfg.safety.ledger,
            // When the ledger is the durable record, it must carry enough to
            // rebuild the id map — otherwise losing local disk loses the
            // mapping even though the data committed.
            store_ids: cfg.safety.ledger_store_ids || cfg.safety.recover_from_ledger,
        })
    }

    /// Connect, waiting for the server if it is not up yet.
    ///
    /// Matters for the resume case specifically: after a server crash the
    /// operator restarts the loader, often while Neo4j is still coming back.
    /// Failing instantly there would turn a recoverable situation into a manual
    /// retry loop for a human.
    pub async fn connect_waiting(cfg: &Config) -> Result<Self> {
        let window = crate::config::parse_duration(&cfg.safety.unavailable_window);
        let probe = crate::config::parse_duration(&cfg.safety.probe_interval);
        let start = std::time::Instant::now();
        let mut warned = false;

        loop {
            // `Graph::connect` builds the pool lazily and returns Ok without
            // touching the network, so a successful return proves nothing. Probe
            // before declaring victory, or the first real query lands outside
            // this loop and defeats the whole point.
            match Self::connect(cfg).await {
                Ok(n) if n.is_alive().await => {
                    if warned {
                        tracing::info!("connected after {:?}", start.elapsed());
                    }
                    return Ok(n);
                }
                Ok(n) => {
                    if start.elapsed() >= window {
                        return Ok(n); // let the caller surface the real error
                    }
                    if !warned {
                        tracing::warn!(
                            "{} is not answering — waiting up to {:?}",
                            cfg.neo4j.uri,
                            window
                        );
                        warned = true;
                    }
                    tokio::time::sleep(probe).await;
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    if !is_unavailable(&msg) || start.elapsed() >= window {
                        return Err(e);
                    }
                    if !warned {
                        tracing::warn!(
                            "cannot reach {} — waiting up to {:?} for it to come up",
                            cfg.neo4j.uri,
                            window
                        );
                        warned = true;
                    }
                    tokio::time::sleep(probe).await;
                }
            }
        }
    }

    /// Index on the ledger label only. Tiny (one entry per batch) and dropped at
    /// finalize, so it has no effect on bulk write throughput.
    pub async fn ensure_ledger_index(&self) -> Result<()> {
        self.graph
            .run(query(&format!(
                "CREATE INDEX _dlt_batch IF NOT EXISTS FOR (b:{LEDGER_LABEL}) ON (b.batchId)"
            )))
            .await?;
        Ok(())
    }

    pub async fn scalar_i64(&self, cypher: &str) -> Result<i64> {
        let mut r = self.graph.execute(query(cypher)).await?;
        match r.next().await? {
            Some(row) => Ok(row.get::<i64>("v").unwrap_or(0)),
            None => Ok(0),
        }
    }

    /// Did this batch commit?
    ///
    /// This is the whole question the ledger exists to answer, and the answer is a
    /// boolean. Reading the marker's presence costs one index seek.
    ///
    /// Sound only because of a strict ordering invariant: a marker is deleted
    /// **after** the local store records the batch COMMITTED. So for a batch the
    /// local store does *not* consider committed, marker-absent unambiguously
    /// means "did not commit" rather than "committed and already swept".
    pub async fn ledger_contains(&self, batch_id: &str) -> Result<bool> {
        let mut r = self
            .graph
            .execute(
                query(&format!(
                    "MATCH (b:{LEDGER_LABEL} {{batchId: $bid}}) RETURN count(b) AS c"
                ))
                .param("bid", batch_id),
            )
            .await?;
        match r.next().await? {
            Some(row) => Ok(row.get::<i64>("c").unwrap_or(0) > 0),
            None => Ok(false),
        }
    }

    /// Optional id array, present only when `ledger_store_ids` is on.
    pub async fn ledger_ids(&self, batch_id: &str) -> Result<Option<Vec<String>>> {
        let mut r = self
            .graph
            .execute(
                query(&format!(
                    "MATCH (b:{LEDGER_LABEL} {{batchId: $bid}}) RETURN b.eids AS eids"
                ))
                .param("bid", batch_id),
            )
            .await?;
        match r.next().await? {
            Some(row) => Ok(row.get::<Vec<String>>("eids").ok()),
            None => Ok(None),
        }
    }

    /// Bulk-delete swept markers. One transaction for the whole slice, so the
    /// per-batch cost of keeping the ledger small amortises to near nothing.
    pub async fn delete_markers(&self, batch_ids: &[String]) -> Result<()> {
        if batch_ids.is_empty() {
            return Ok(());
        }
        self.graph
            .run(
                query(&format!(
                    "UNWIND $ids AS id
                     MATCH (b:{LEDGER_LABEL} {{batchId: id}})
                     DELETE b"
                ))
                .param("ids", batch_ids.to_vec()),
            )
            .await?;
        Ok(())
    }

    /// Create one batch of nodes and return their elementIds, in input order.
    ///
    /// `labels` is the full label set for the batch; rows are grouped by label set
    /// upstream so the labels can be static in the query (no dynamic-label syntax).
    pub async fn write_nodes(
        &self,
        labels: &[String],
        rows: Vec<Value>,
        batch_id: &str,
    ) -> Outcome {
        let label_expr = labels
            .iter()
            .map(|l| format!(":`{}`", l.replace('`', "")))
            .collect::<String>();

        let cypher = if self.ledger && self.store_ids {
            // Belt-and-braces mode: the marker carries the ids, so a lost response
            // is recoverable from the ledger alone. Costs ~8 GB per 10^9 nodes.
            format!(
                "UNWIND $rows AS row
                 CREATE (n{label_expr})
                 SET n = row.props
                 WITH collect(elementId(n)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId: $bid, eids: eids}})
                 RETURN eids"
            )
        } else if self.ledger {
            // Default: the marker is a bare commit flag. One node, one property,
            // no array, and swept shortly after.
            format!(
                "UNWIND $rows AS row
                 CREATE (n{label_expr})
                 SET n = row.props
                 WITH collect(elementId(n)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId: $bid}})
                 RETURN eids"
            )
        } else {
            format!(
                "UNWIND $rows AS row
                 CREATE (n{label_expr})
                 SET n = row.props
                 RETURN collect(elementId(n)) AS eids"
            )
        };

        let q = query(&cypher)
            .param("rows", json_list(&rows))
            .param("bid", batch_id);

        self.run_returning_eids(q).await
    }

    /// Create a bridge node together with both of its relationships, in one
    /// statement.
    ///
    /// The point is what is *absent*: no `RETURN` of the new node's id, because
    /// nothing outside this transaction ever needs it. A bridge node exists only
    /// to join two others, so keeping it out of the key->id map turns a ~100 GB
    /// map into a ~0.1 GB one at a billion rows (../PLAN.md §7, Model 1).
    ///
    /// It also collapses three passes into one: without this, the same data is
    /// a node load plus two relationship loads, each re-reading the input.
    pub async fn write_bridge(
        &self,
        label: &str,
        start_rel: &str,
        end_rel: &str,
        rows: Vec<Value>,
        batch_id: &str,
    ) -> Outcome {
        let l = label.replace('`', "");
        let sr = start_rel.replace('`', "");
        let er = end_rel.replace('`', "");

        let ledger_clause = if self.ledger {
            format!("CREATE (:{LEDGER_LABEL} {{batchId: $bid}})")
        } else {
            String::new()
        };

        let cypher = format!(
            "UNWIND $rows AS row
             MATCH (a) WHERE elementId(a) = row.s
             MATCH (b) WHERE elementId(b) = row.e
             CREATE (a)-[:`{sr}`]->(n:`{l}`)-[:`{er}`]->(b)
             SET n = row.props
             WITH collect(elementId(n)) AS eids
             {ledger_clause}
             RETURN eids"
        );

        let q = query(&cypher)
            .param("rows", json_list(&rows))
            .param("bid", batch_id);
        self.run_returning_eids(q).await
    }

    /// Day-1 variant: MERGE rather than CREATE, for a `unique_pair` type whose
    /// endpoints both pre-date this run and may therefore already be connected.
    ///
    /// MERGE between two nodes that are already bound by elementId walks the
    /// smaller endpoint's relationship chain — it needs no index, which is the
    /// whole reason this is affordable. `SET r += props` updates an existing
    /// relationship's properties rather than replacing them.
    ///
    /// Batches are homogeneous by construction: resolve decides CREATE or MERGE
    /// per batch, so this never mixes with the create path.
    pub async fn merge_rels(
        &self,
        rel_type: &str,
        rows: Vec<Value>,
        batch_id: &str,
        has_props: bool,
    ) -> Outcome {
        let t = rel_type.replace('`', "");
        let set_clause = if has_props { "SET r += row.props" } else { "" };
        let ledger = if self.ledger {
            format!("CREATE (:{LEDGER_LABEL} {{batchId: $bid}})")
        } else {
            String::new()
        };
        let cypher = format!(
            "UNWIND $rows AS row
             MATCH (a) WHERE elementId(a) = row.s
             MATCH (b) WHERE elementId(b) = row.e
             MERGE (a)-[r:`{t}`]->(b)
             {set_clause}
             WITH collect(elementId(r)) AS eids
             {ledger}
             RETURN eids"
        );
        let q = query(&cypher)
            .param("rows", json_list(&rows))
            .param("bid", batch_id);
        self.run_returning_eids(q).await
    }

    /// Create one batch of relationships between already-known elementIds.
    ///
    /// `has_props` selects the property-less fast path (../PLAN.md §6): when a type
    /// carries no properties the rows are two id columns and the `SET` is skipped.
    /// Extend a chain and move its tail pointer, one row per owner.
    ///
    /// The whole point of this statement is the `OPTIONAL MATCH` on the tail
    /// pointer. The chain's existing last member is an unindexed temporal node:
    /// there is no index to seek it on and the feed does not contain it. But it
    /// is exactly one hop from the owner, and the owner is indexed and already
    /// resolved to an elementId. So the node that cannot be looked up is
    /// reached by traversing to it instead.
    ///
    /// `prev IS NULL` distinguishes the two cases without a second round trip:
    /// no tail pointer means the chain starts here, so the head pointer is
    /// created; a tail pointer means the chain continues, so the arriving head
    /// is linked onto it.
    pub async fn write_chain_anchor(
        &self,
        next: &str,
        first: Option<&str>,
        latest: Option<&str>,
        rows: Vec<Value>,
        batch_id: &str,
    ) -> Outcome {
        let n = next.replace('`', "");
        let mut body = String::from(
            "UNWIND $rows AS row
             MATCH (o) WHERE elementId(o) = row.o
             MATCH (h) WHERE elementId(h) = row.h
             MATCH (t) WHERE elementId(t) = row.t\n",
        );

        match latest {
            Some(l) => {
                let l = l.replace('`', "");
                // `prev = h` happens when the feed re-includes the member that
                // is already the tail — legitimate for an indexed chain level,
                // where re-feeding is deduplicated rather than duplicated.
                // Without the guard the tail is linked to itself.
                body.push_str(&format!(
                    "OPTIONAL MATCH (o)-[old:`{l}`]->(prev)
                     FOREACH (p IN CASE WHEN prev IS NULL OR prev = h THEN []
                                        ELSE [prev] END |
                       CREATE (p)-[:`{n}`]->(h))\n"
                ));
                if let Some(f) = first {
                    let f = f.replace('`', "");
                    body.push_str(&format!(
                        "FOREACH (_ IN CASE WHEN prev IS NULL THEN [1] ELSE [] END |
                           CREATE (o)-[:`{f}`]->(h))\n"
                    ));
                }
                // Deleting a null relationship is a no-op, so the first load of
                // a chain needs no special case.
                body.push_str(&format!("DELETE old\nCREATE (o)-[:`{l}`]->(t)\n"));
            }
            // No tail pointer declared: the chain can only ever be written
            // whole, so there is nothing to find and nothing to move.
            None => {
                if let Some(f) = first {
                    let f = f.replace('`', "");
                    body.push_str(&format!("CREATE (o)-[:`{f}`]->(h)\n"));
                }
            }
        }

        let cypher = if self.ledger {
            format!(
                "{body} WITH collect(elementId(o)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId: $bid}})
                 RETURN eids"
            )
        } else {
            format!("{body} RETURN collect(elementId(o)) AS eids")
        };

        let q = query(&cypher)
            .param("rows", json_list(&rows))
            .param("bid", batch_id);
        self.run_returning_eids(q).await
    }

    pub async fn write_rels(
        &self,
        rel_type: &str,
        rows: Vec<Value>,
        batch_id: &str,
        has_props: bool,
    ) -> Outcome {
        let t = rel_type.replace('`', "");
        let set_clause = if has_props { "SET r = row.props" } else { "" };

        // Relationship batches never store ids. The rel phase only ever asks the
        // ledger whether a batch committed — there is no mapping to rebuild, so
        // the array would be pure overhead on the larger of the two datasets.
        let cypher = if self.ledger {
            format!(
                "UNWIND $rows AS row
                 MATCH (a) WHERE elementId(a) = row.s
                 MATCH (b) WHERE elementId(b) = row.e
                 CREATE (a)-[r:`{t}`]->(b)
                 {set_clause}
                 WITH collect(elementId(r)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId: $bid}})
                 RETURN eids"
            )
        } else {
            format!(
                "UNWIND $rows AS row
                 MATCH (a) WHERE elementId(a) = row.s
                 MATCH (b) WHERE elementId(b) = row.e
                 CREATE (a)-[r:`{t}`]->(b)
                 {set_clause}
                 RETURN collect(elementId(r)) AS eids"
            )
        };

        let q = query(&cypher)
            .param("rows", json_list(&rows))
            .param("bid", batch_id);

        self.run_returning_eids(q).await
    }

    async fn run_returning_eids(&self, q: neo4rs::Query) -> Outcome {
        match self.graph.execute(q).await {
            Ok(mut stream) => match stream.next().await {
                Ok(Some(row)) => match row.get::<Vec<String>>("eids") {
                    Ok(eids) => Outcome::Committed(eids),
                    Err(e) => Outcome::Indeterminate(format!("decoding eids: {e}")),
                },
                // No row back but no error: the server accepted and returned
                // nothing. Treat as indeterminate rather than assuming either way.
                Ok(None) => Outcome::Indeterminate("no rows returned".into()),
                Err(e) => classify(&e.to_string()),
            },
            Err(e) => classify(&e.to_string()),
        }
    }

    /// Indexes and constraints already present on the labels being loaded.
    ///
    /// The plan assumes an unindexed bulk load, but some labels may legitimately
    /// carry an index already (../PLAN.md §9 — the application's own primary-key
    /// index). That is not an error, but it is worth surfacing: every CREATE then
    /// also writes the index, and a uniqueness constraint can reject a whole batch.
    pub async fn indexes_on(&self, labels: &[String]) -> Result<Vec<IndexInfo>> {
        let mut out = Vec::new();
        let mut r = self
            .graph
            .execute(query(
                "SHOW INDEXES YIELD name, type, entityType, labelsOrTypes, properties,
                                    owningConstraint
                 RETURN name, type, entityType, labelsOrTypes, properties, owningConstraint",
            ))
            .await?;
        while let Some(row) = r.next().await? {
            let on: Vec<String> = row.get("labelsOrTypes").unwrap_or_default();
            if !on.iter().any(|l| labels.iter().any(|w| w == l)) {
                continue;
            }
            out.push(IndexInfo {
                name: row.get("name").unwrap_or_default(),
                kind: row.get("type").unwrap_or_default(),
                entity: row.get("entityType").unwrap_or_default(),
                on,
                props: row.get("properties").unwrap_or_default(),
                constraint: row.get::<Option<String>>("owningConstraint").unwrap_or(None),
            });
        }
        Ok(out)
    }

    /// How many of these elementIds actually exist? Used as a staleness probe.
    pub async fn count_by_element_ids(&self, eids: &[String]) -> Result<i64> {
        let mut r = self
            .graph
            .execute(
                query(
                    "UNWIND $ids AS id
                     MATCH (n) WHERE elementId(n) = id
                     RETURN count(n) AS v",
                )
                .param("ids", eids.to_vec()),
            )
            .await?;
        match r.next().await? {
            Some(row) => Ok(row.get::<i64>("v").unwrap_or(0)),
            None => Ok(0),
        }
    }

    /// Other transactions running right now, excluding our own and the system's.
    ///
    /// A bulk load is a controlled operation and is expected to run in
    /// isolation: the contention design assumes the only writers are this
    /// loader's own partitions. Concurrent application transactions break that
    /// assumption, and can also deadlock against batches that would otherwise
    /// never contend. Worth reporting, not worth refusing to run over.
    pub async fn concurrent_transactions(&self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut r = self
            .graph
            .execute(query(
                "SHOW TRANSACTIONS YIELD transactionId, currentQuery, username, elapsedTime
                 RETURN transactionId AS id, currentQuery AS q, username AS u,
                        elapsedTime AS t",
            ))
            .await?;
        while let Some(row) = r.next().await? {
            let q: String = row.get("q").unwrap_or_default();
            // Skip our own probe and anything that is not doing real work.
            if q.contains("SHOW TRANSACTIONS") || q.trim().is_empty() {
                continue;
            }
            let id: String = row.get("id").unwrap_or_default();
            let u: String = row.get("u").unwrap_or_default();
            let short: String = q.chars().take(70).collect();
            out.push(format!("{id} [{u}] {short}"));
        }
        Ok(out)
    }

    /// Is the server answering?
    pub async fn is_alive(&self) -> bool {
        matches!(self.graph.run(query("RETURN 1")).await, Ok(()))
    }

    /// Block until the server answers again, or the window expires.
    ///
    /// Returns true if it came back. Logs once on the way down and once on the
    /// way up, rather than per probe, so a long outage does not flood the log.
    pub async fn wait_until_available(
        &self,
        window: std::time::Duration,
        probe: std::time::Duration,
        context: &str,
    ) -> bool {
        let start = std::time::Instant::now();
        tracing::warn!(
            "{context}: server unreachable — waiting up to {:?} for it to return",
            window
        );
        let mut probes = 0u32;
        while start.elapsed() < window {
            tokio::time::sleep(probe).await;
            probes += 1;
            if self.is_alive().await {
                tracing::info!(
                    "server is back after {:?} ({probes} probe(s)); resuming",
                    start.elapsed()
                );
                return true;
            }
        }
        tracing::error!(
            "server still unreachable after {:?}; giving up. The run is resumable: \
             re-run the same command once it is back.",
            start.elapsed()
        );
        false
    }

    pub async fn count_label(&self, label: &str) -> Result<i64> {
        let l = label.replace('`', "");
        self.scalar_i64(&format!("MATCH (n:`{l}`) RETURN count(n) AS v"))
            .await
    }

    /// Label cardinality from the count store — O(1), no scan.
    pub async fn label_count(&self, label: &str) -> Result<i64> {
        let l = label.replace('`', "");
        self.scalar_i64(&format!("MATCH (n:`{l}`) RETURN count(n) AS v"))
            .await
    }

    pub async fn count_rel(&self, ty: &str) -> Result<i64> {
        let t = ty.replace('`', "");
        self.scalar_i64(&format!("MATCH ()-[r:`{t}`]->() RETURN count(r) AS v"))
            .await
    }

    /// Delete ledger nodes in batches and drop the index.
    pub async fn finalize_ledger(&self) -> Result<i64> {
        let mut total = 0i64;
        loop {
            let n = self
                .scalar_i64(&format!(
                    "MATCH (b:{LEDGER_LABEL}) WITH b LIMIT 10000
                     DETACH DELETE b RETURN count(*) AS v"
                ))
                .await?;
            total += n;
            if n == 0 {
                break;
            }
        }
        self.graph
            .run(query("DROP INDEX _dlt_batch IF EXISTS"))
            .await
            .ok();
        Ok(total)
    }
}

/// Decide whether a driver error leaves the transaction's fate known or unknown.
///
/// Erring toward `Indeterminate` is the safe direction: it costs one ledger lookup,
/// whereas wrongly classifying a committed batch as `Failed` duplicates data.
fn classify(msg: &str) -> Outcome {
    let m = msg.to_ascii_lowercase();
    let definitely_failed = m.contains("syntaxerror")
        || m.contains("invalid syntax")
        || m.contains("constraintvalidationfailed")
        || m.contains("typeerror")
        || m.contains("parameter missing")
        || m.contains("unauthorized")
        || m.contains("authenticationrate");
    if definitely_failed {
        Outcome::Failed(msg.to_string())
    } else {
        Outcome::Indeterminate(msg.to_string())
    }
}

/// The server itself is unreachable — crashed, restarting, or partitioned away.
///
/// Distinct from a transient *batch* failure: nothing about the batch is wrong,
/// so it should not consume the batch's retry budget. A controlled load may run
/// for hours and should survive a server restart in the middle of it.
pub fn is_unavailable(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("connection refused")
        || m.contains("connection reset")
        || m.contains("connection closed")
        || m.contains("broken pipe")
        || m.contains("no route to host")
        || m.contains("network is unreachable")
        || m.contains("os error 61")      // ECONNREFUSED
        || m.contains("os error 54")      // ECONNRESET
        || m.contains("os error 32")      // EPIPE
        || m.contains("unable to connect")
        || m.contains("connectionacquisitiontimeout")
        || m.contains("serviceunavailable")
        || m.contains("database is unavailable")
        || m.contains("not up to the requested version")
}

/// True when a failure is worth retrying rather than recording as terminal.
pub fn is_transient(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("deadlock")
        || m.contains("transient")
        || m.contains("connection")
        || m.contains("timed out")
        || m.contains("timeout")
        || m.contains("broken pipe")
        || m.contains("no rows returned")
}

// JSON -> PackStream ---------------------------------------------------------
//
// ../PLAN.md §4 argues for a streaming transcode rather than building a DOM and
// walking it. This slice does the straightforward thing (serde_json::Value in,
// BoltType out) because correctness matters more than throughput at this stage;
// the M0 benchmark is where the streaming version earns its place.

pub fn json_to_bolt(v: &Value) -> BoltType {
    match v {
        Value::Null => BoltType::Null(BoltNull),
        Value::Bool(b) => BoltType::Boolean(BoltBoolean { value: *b }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                BoltType::Integer(BoltInteger { value: i })
            } else {
                BoltType::Float(BoltFloat {
                    value: n.as_f64().unwrap_or(0.0),
                })
            }
        }
        Value::String(s) => BoltType::String(BoltString {
            value: s.to_string(),
        }),
        Value::Array(a) => BoltType::List(BoltList {
            value: a.iter().map(json_to_bolt).collect(),
        }),
        Value::Object(o) => {
            let mut m = HashMap::with_capacity(o.len());
            for (k, val) in o {
                // A null property is dropped rather than sent: Cypher's
                // `SET n.k = null` would remove it anyway, so sending it is pure
                // wire cost. Absence is the normal case (../PLAN.md §4).
                if val.is_null() {
                    continue;
                }
                m.insert(BoltString { value: k.clone() }, json_to_bolt(val));
            }
            BoltType::Map(BoltMap { value: m })
        }
    }
}

fn json_list(rows: &[Value]) -> BoltType {
    BoltType::List(BoltList {
        value: rows.iter().map(json_to_bolt).collect(),
    })
}

pub fn server_version(graph: &Graph) -> impl std::future::Future<Output = Result<String>> + '_ {
    async move {
        let mut r = graph
            .execute(query(
                "CALL dbms.components() YIELD name, versions, edition
                 RETURN versions[0] AS v, edition AS e",
            ))
            .await?;
        match r.next().await? {
            Some(row) => {
                let v: String = row.get("v").unwrap_or_default();
                let e: String = row.get("e").unwrap_or_default();
                Ok(format!("{v} ({e})"))
            }
            None => Err(anyhow!("no version returned")),
        }
    }
}
