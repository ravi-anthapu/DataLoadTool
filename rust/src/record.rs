//! `dlt run-record` — emit a machine-readable record of what a load actually did.
//!
//! This is the loader's side of the feedback loop in ../AGENT-PLAN.md §9. The
//! advisor half is only as good as the evidence it can query, and the lesson
//! from building this tool is that the decisions that mattered were the measured
//! ones, not the reasoned ones: 8 workers beat 16, Spark was 95x slower than a
//! single process, two indexes turned 30 minutes into 8 hours. None of that is
//! derivable from a schema.
//!
//! So the record is deliberately *raw*. It reports what happened and the
//! conditions it happened under; it draws no conclusions. Interpretation belongs
//! upstream, where it can be compared against other runs of a similar shape.

use crate::config::Config;
use crate::control::Control;
use crate::neo::Neo;
use anyhow::Result;
use serde_json::{Value, json};

/// Server facts worth recording, because a throughput number is meaningless
/// without them. Captured at load time rather than report time — by then the
/// server may have been resized.
pub async fn capture_server_facts(cfg: &Config, ctl: &Control, neo: &Neo) {
    let settings = [
        "server.memory.heap.max_size",
        "server.memory.pagecache.size",
        "dbms.memory.transaction.total.max",
    ];
    let list = settings
        .iter()
        .map(|s| format!("\"{s}\""))
        .collect::<Vec<_>>()
        .join(",");

    if let Ok(mut r) = neo
        .graph
        .execute(neo4rs::query(&format!(
            "SHOW SETTINGS YIELD name, value WHERE name IN [{list}] RETURN name, value"
        )))
        .await
    {
        while let Ok(Some(row)) = r.next().await {
            let (Ok(n), Ok(v)) = (row.get::<String>("name"), row.get::<String>("value")) else {
                continue;
            };
            // `SHOW SETTINGS` already returns names like `server.memory.*`;
            // prefixing again gives `server.server.memory.*`.
            let key = if n.starts_with("server.") || n.starts_with("dbms.") {
                n.clone()
            } else {
                format!("server.{n}")
            };
            let _ = ctl.set_meta(&key, &v);
        }
    }

    if let Ok(v) = crate::neo::server_version(&neo.graph).await {
        let _ = ctl.set_meta("server.version", &v);
    }
    let _ = ctl.set_meta("config.node_workers", &cfg.concurrency.node_workers.to_string());
    let _ = ctl.set_meta("config.rel_workers", &cfg.concurrency.rel_workers.to_string());
    let _ = ctl.set_meta(
        "config.node_batch_rows",
        &cfg.batching.node_batch_rows.to_string(),
    );
    let _ = ctl.set_meta(
        "config.rel_batch_rows",
        &cfg.batching.rel_batch_rows.to_string(),
    );
    // Shape flags: what made this load structurally what it was.
    let bridges: Vec<&str> = cfg
        .nodes
        .iter()
        .filter(|n| n.bridge.is_some())
        .map(|n| n.label.as_str())
        .collect();
    let _ = ctl.set_meta("shape.bridge_labels", &bridges.join(","));
    let owned: Vec<&str> = cfg
        .nodes
        .iter()
        .filter(|n| n.owner_field.is_some())
        .map(|n| n.label.as_str())
        .collect();
    let _ = ctl.set_meta("shape.owner_keyed_labels", &owned.join(","));
}

pub fn run(cfg: &Config) -> Result<()> {
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    let stats = ctl.entity_stats()?;

    let mut meta = serde_json::Map::new();
    for (k, v) in ctl.all_meta()? {
        meta.insert(k, Value::String(v));
    }

    let mut entities = Vec::new();
    let mut total_rows = 0i64;
    let mut run_t0: Option<i64> = None;
    let mut run_t1: Option<i64> = None;

    for s in &stats {
        // `rels_src` is the pre-resolve registration of source files, not work
        // done against the database. Counting it would double-count every
        // relationship in the totals.
        let is_work = s.phase != "rels_src";
        if is_work {
            total_rows += s.rows;
        }
        if is_work {
            if let Some(t) = s.t0 {
                run_t0 = Some(run_t0.map_or(t, |c: i64| c.min(t)));
            }
            if let Some(t) = s.t1 {
                run_t1 = Some(run_t1.map_or(t, |c: i64| c.max(t)));
            }
        }

        let wall_ms = match (s.t0, s.t1) {
            (Some(a), Some(b)) if b > a => b - a,
            _ => 0,
        };
        let rate = if wall_ms > 0 {
            (s.rows as f64) / (wall_ms as f64 / 1000.0)
        } else {
            0.0
        };
        // Summed batch time over wall clock. Well below the configured worker
        // count means the bottleneck is upstream of the server — reading,
        // parsing, or simply not enough work in flight.
        let effective_concurrency = if wall_ms > 0 {
            (s.busy_ms as f64) / (wall_ms as f64)
        } else {
            0.0
        };

        // The loader encodes property shape into `entity` as "TYPE\u{1}p|n".
        // Internal encoding has no business in a record other systems consume.
        let (entity, shape) = match s.entity.split_once('\u{1}') {
            Some((e, "n")) => (e, Some("none")),
            Some((e, _)) => (e, Some("uniform")),
            None => (s.entity.as_str(), None),
        };

        entities.push(json!({
            "phase": s.phase,
            "entity": entity,
            "property_shape": shape,
            "counts_toward_totals": is_work,
            "wave": s.wave,
            "chunks": s.chunks,
            "rows": s.rows,
            "committed_chunks": s.committed,
            "incomplete_chunks": s.incomplete,
            "max_attempts": s.max_attempts,
            "chunks_retried": s.retried,
            "wall_ms": wall_ms,
            "rows_per_sec": (rate * 10.0).round() / 10.0,
            "effective_concurrency": (effective_concurrency * 100.0).round() / 100.0,
        }));
    }

    let wall = match (run_t0, run_t1) {
        (Some(a), Some(b)) if b > a => b - a,
        _ => 0,
    };

    let record = json!({
        "schema": "dlt.run-record/v1",
        "run": cfg.run.name,
        "database": cfg.neo4j.database,
        "meta": Value::Object(meta),
        "totals": {
            "rows": total_rows,
            "wall_ms": wall,
            "rows_per_sec": if wall > 0 {
                ((total_rows as f64 / (wall as f64 / 1000.0)) * 10.0).round() / 10.0
            } else { 0.0 },
        },
        "entities": entities,
        // Left for a human. The most valuable field in the whole record is what
        // somebody changed afterwards and why — that is the ground truth on
        // where the advice was wrong, and nothing else can supply it.
        "operator_notes": Value::Null,
        "overrides": Value::Null,
    });

    println!("{}", serde_json::to_string_pretty(&record)?);
    Ok(())
}
