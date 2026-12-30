//! Phase 5: reconcile counts, drop the ledger, and (destructively) reset.

use crate::config::Config;
use crate::control::Control;
use crate::neo::{LEDGER_LABEL, Neo};
use anyhow::{Result, anyhow};
use neo4rs::query;

pub async fn run(cfg: &Config) -> Result<()> {
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    let neo = Neo::connect(cfg).await?;

    let mut bad = 0usize;
    println!("\n{:<20} {:>12} {:>12}  {}", "entity", "expected", "in neo4j", "");
    println!("{}", "-".repeat(60));

    for src in &cfg.nodes {
        let expected = ctl.expected_rows("nodes", &src.label)?;
        let actual = neo.count_label(&src.label).await?;
        let mark = if expected == actual {
            "ok"
        } else {
            bad += 1;
            "MISMATCH"
        };
        println!("{:<20} {expected:>12} {actual:>12}  {mark}", src.label);
    }

    for src in &cfg.relationships {
        // The resolve phase records entity as "TYPE\u{1}<shape>".
        let expected: i64 = ctl
            .entities("rels")?
            .iter()
            .filter(|e| e.split('\u{1}').next() == Some(src.rel_type.as_str()))
            .map(|e| ctl.expected_rows("rels", e).unwrap_or(0))
            .sum();
        let actual = neo.count_rel(&src.rel_type).await?;
        let mark = if expected == actual {
            "ok"
        } else {
            bad += 1;
            "MISMATCH"
        };
        println!("{:<20} {expected:>12} {actual:>12}  {mark}", src.rel_type);
    }

    let ledger = neo
        .scalar_i64(&format!("MATCH (b:{LEDGER_LABEL}) RETURN count(b) AS v"))
        .await?;
    println!("{}", "-".repeat(60));
    println!("ledger nodes outstanding: {ledger} (run `dlt finalize` to remove)\n");

    if bad > 0 {
        return Err(anyhow!("{bad} count mismatch(es)"));
    }
    println!("all counts reconcile\n");
    Ok(())
}

pub async fn finalize(cfg: &Config, create_indexes: bool) -> Result<()> {
    let neo = Neo::connect(cfg).await?;
    let n = neo.finalize_ledger().await?;
    tracing::info!("finalize: removed {n} ledger nodes and dropped the ledger index");

    let model = crate::planner::load_model(cfg)?;

    // Index only what is actually looked up. Temporal nodes — encounters,
    // transactions, events — are reached by traversing from their context node
    // and never queried directly, so indexing them is pure cost. Measured on real
    // data: 1B nodes in 30 min unindexed vs 8 hours with two indexes present.
    // Temporal nodes typically outnumber context nodes ~100:1, so this decision
    // governs ~99% of the volume.
    let mut planned: Vec<(&str, &str)> = Vec::new();
    let mut skipped: Vec<&str> = Vec::new();

    for src in &cfg.nodes {
        let want = src.indexed.unwrap_or_else(|| model.should_index(&src.label));
        match (want, &src.pk_field) {
            (true, Some(pk)) => planned.push((&src.label, pk)),
            (true, None) => tracing::warn!(
                "{}: marked for indexing but no pk_field configured — skipping",
                src.label
            ),
            (false, _) => skipped.push(&src.label),
        }
    }

    if !skipped.is_empty() {
        tracing::info!(
            "not indexing {} (temporal/owned — reached via their context node, never \
             looked up directly)",
            skipped.join(", ")
        );
    }

    if planned.is_empty() {
        tracing::info!("no indexes to create");
        return Ok(());
    }

    if !create_indexes {
        println!("\nindexes that `dlt finalize --create-indexes` would create:");
        for (label, pk) in &planned {
            println!("  CREATE INDEX FOR (n:{label}) ON (n.{pk})");
        }
        println!();
        return Ok(());
    }

    for (label, pk) in &planned {
        let l = label.replace('`', "");
        tracing::info!("creating index on {l}({pk})");
        neo.graph
            .run(query(&format!(
                "CREATE INDEX IF NOT EXISTS FOR (n:`{l}`) ON (n.`{pk}`)"
            )))
            .await?;
    }
    neo.graph.run(query("CALL db.awaitIndexes(600)")).await.ok();
    tracing::info!("finalize: {} index(es) online", planned.len());
    Ok(())
}

/// Delete in batches, halving when the server reports transaction-memory
/// pressure and recovering once it succeeds again.
async fn delete_loop(neo: &Neo, cypher: &str) -> Result<i64> {
    let mut lim: i64 = 10_000;
    let mut total = 0i64;
    loop {
        let q = neo4rs::query(cypher).param("lim", lim);
        let res = async {
            let mut r = neo.graph.execute(q).await?;
            let v = match r.next().await? {
                Some(row) => row.get::<i64>("v").unwrap_or(0),
                None => 0,
            };
            Ok::<i64, anyhow::Error>(v)
        }
        .await;

        match res {
            Ok(0) => return Ok(total),
            Ok(n) => {
                total += n;
                // Creep back up after a successful batch.
                if lim < 10_000 {
                    lim = (lim * 2).min(10_000);
                }
            }
            Err(e) => {
                let msg = format!("{e:#}");
                if msg.contains("MemoryPoolOutOfMemory") && lim > 250 {
                    lim /= 2;
                    tracing::warn!("transaction memory pressure; delete batch -> {lim}");
                } else {
                    return Err(e);
                }
            }
        }
    }
}

/// Delete everything this tool created, in the database and on disk.
pub async fn reset(cfg: &Config, yes: bool) -> Result<()> {
    if !yes {
        return Err(anyhow!(
            "refusing to delete data without --yes.\n\
             This removes every node with a label from [[nodes]], every relationship \
             type from [[relationships]], all ledger nodes, the control database and \
             the id map in `{}`.",
            cfg.path(&cfg.storage.control_db).display()
        ));
    }
    let neo = Neo::connect(cfg).await?;

    // Delete in adaptive batches. A fixed 50k DETACH DELETE blows
    // `dbms.memory.transaction.total.max` on a default-configured server — a
    // node with two relationships is three entity deletions, so 50k nodes is
    // 150k mutations in one transaction. Back off on memory pressure instead of
    // failing the reset.
    for src in &cfg.relationships {
        let t = src.rel_type.replace('`', "");
        let n = delete_loop(&neo, &format!(
            "MATCH ()-[r:`{t}`]->() WITH r LIMIT $lim DELETE r RETURN count(*) AS v"
        )).await?;
        tracing::info!("deleted {n} relationships :{t}");
    }
    for src in &cfg.nodes {
        let l = src.label.replace('`', "");
        let n = delete_loop(&neo, &format!(
            "MATCH (x:`{l}`) WITH x LIMIT $lim DETACH DELETE x RETURN count(*) AS v"
        )).await?;
        tracing::info!("deleted {n} nodes :{l}");
    }
    neo.finalize_ledger().await?;
    neo.graph.run(query("DROP INDEX _dlt_batch IF EXISTS")).await.ok();

    for p in [
        cfg.path(&cfg.storage.control_db),
        cfg.path(&format!("{}-wal", cfg.storage.control_db)),
        cfg.path(&format!("{}-shm", cfg.storage.control_db)),
        cfg.path(&cfg.storage.id_map),
        // Drop the generation token too, so the next load gets a fresh one and
        // any resolved data built against this one is correctly rejected.
        cfg.path(&cfg.storage.id_map).with_extension("generation"),
    ] {
        std::fs::remove_file(&p).ok();
    }
    std::fs::remove_dir_all(cfg.path(&cfg.storage.resolved_dir)).ok();
    tracing::info!("reset complete");
    Ok(())
}
