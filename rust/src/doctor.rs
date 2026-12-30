//! `dlt doctor` — validate the M0 assumptions against the live server.
//!
//! ../PLAN.md M0 lists assumptions the exactly-once design rests on. They are
//! version-sensitive and were explicitly flagged as "measure, do not assume".
//! This command measures them.

use crate::config::Config;
use crate::neo::{LEDGER_LABEL, Neo, server_version};
use anyhow::Result;
use neo4rs::query;

const PROBE: &str = "_DltProbe";

pub async fn run(cfg: &Config) -> Result<()> {
    let neo = Neo::connect(cfg).await?;
    println!();

    let mut pass = 0;
    let mut fail = 0;
    let mut note = 0;

    macro_rules! report {
        ($ok:expr, $name:expr, $detail:expr) => {{
            let (tag, _) = if $ok {
                pass += 1;
                ("PASS", ())
            } else {
                fail += 1;
                ("FAIL", ())
            };
            println!("[{tag}] {:<34} {}", $name, $detail);
        }};
    }

    // --- server identity ---------------------------------------------------
    match server_version(&neo.graph).await {
        Ok(v) => {
            note += 1;
            println!("[INFO] {:<34} {v}", "server version");
        }
        Err(e) => println!("[WARN] {:<34} {e}", "server version"),
    }

    // --- isolation: is anything else writing? -----------------------------
    // A load is a controlled operation. The contention design in ../PLAN.md §7
    // assumes this loader's partitions are the only writers; an application
    // transaction running alongside can deadlock against batches that were
    // supposed to be disjoint by construction.
    match neo.concurrent_transactions().await {
        Ok(tx) if tx.len() > 1 => {
            note += 1;
            println!(
                "[WARN] {:<34} {} other transaction(s) active — load in isolation",
                "concurrent transactions",
                tx.len() - 1
            );
            for q in tx.iter().take(5) {
                println!("       {q}");
            }
        }
        Ok(_) => {
            note += 1;
            println!(
                "[INFO] {:<34} none — the loader has the database to itself",
                "concurrent transactions"
            );
        }
        Err(e) => println!("[WARN] {:<34} could not check: {e}", "concurrent transactions"),
    }

    // --- pre-existing indexes on target labels -----------------------------
    // Not a failure: the application may already index its primary key on some
    // labels. But CREATE then maintains those indexes as it writes, and a
    // uniqueness constraint can reject a whole batch.
    let labels: Vec<String> = cfg.nodes.iter().map(|n| n.label.clone()).collect();
    match neo.indexes_on(&labels).await {
        Ok(ix) if !ix.is_empty() => {
            note += 1;
            println!(
                "[INFO] {:<34} {} found — CREATE will maintain them during the load",
                "pre-existing indexes", ix.len()
            );
            for i in &ix {
                println!("       {}", i.describe());
            }
        }
        Ok(_) => {
            note += 1;
            println!(
                "[INFO] {:<34} none on target labels (unindexed bulk load)",
                "pre-existing indexes"
            );
        }
        Err(e) => println!("[WARN] {:<34} {e}", "pre-existing indexes"),
    }

    // Clean any leftovers from a previous doctor run.
    neo.graph
        .run(query(&format!("MATCH (n:{PROBE}) DETACH DELETE n")))
        .await
        .ok();

    // --- gate 1: elementId round-trip and seek -----------------------------
    let eid_ok = match neo
        .graph
        .execute(query(&format!(
            "CREATE (n:{PROBE} {{k:'a'}}) RETURN elementId(n) AS v"
        )))
        .await
    {
        Ok(mut r) => match r.next().await {
            Ok(Some(row)) => {
                let eid: String = row.get("v").unwrap_or_default();
                let back = neo
                    .graph
                    .execute(
                        query(&format!(
                            "MATCH (n:{PROBE}) WHERE elementId(n) = $e RETURN n.k AS v"
                        ))
                        .param("e", eid.clone()),
                    )
                    .await;
                match back {
                    Ok(mut rr) => matches!(
                        rr.next().await,
                        Ok(Some(ref row2)) if row2.get::<String>("v").unwrap_or_default() == "a"
                    ),
                    Err(_) => false,
                }
            }
            _ => false,
        },
        Err(_) => false,
    };
    report!(
        eid_ok,
        "elementId() round-trip",
        "lookup by elementId returns the right node"
    );

    // --- gate 2: is id() still available? ----------------------------------
    // Deprecated in Neo4j 5. If it is gone, the id map must store elementId
    // strings (or their numeric suffix) rather than i64 — ../PLAN.md §4/§5.
    let id_ok = neo
        .graph
        .execute(query(&format!("MATCH (n:{PROBE}) RETURN id(n) AS v")))
        .await
        .is_ok();
    note += 1;
    println!(
        "[INFO] {:<34} {}",
        "id() availability",
        if id_ok {
            "available (deprecated) — i64 ids viable, 8 bytes/node"
        } else {
            "REMOVED — must use elementId strings; plan §5 sizing assumption changes"
        }
    );

    // --- gate 3: does collect() preserve UNWIND order? ---------------------
    // The ledger stores only the id array; keys are recovered by re-reading the
    // chunk and zipping. That is only sound if order is preserved.
    let order_ok = match neo
        .graph
        .execute(query(&format!(
            "UNWIND range(1,2000) AS i
             CREATE (n:{PROBE} {{seq:i}})
             WITH collect(n.seq) AS s
             RETURN s AS v"
        )))
        .await
    {
        Ok(mut r) => match r.next().await {
            Ok(Some(row)) => {
                let s: Vec<i64> = row.get("v").unwrap_or_default();
                s.len() == 2000 && s.windows(2).all(|w| w[0] < w[1])
            }
            _ => false,
        },
        Err(_) => false,
    };
    report!(
        order_ok,
        "collect() preserves UNWIND order",
        if order_ok {
            "ledger may store ids only (8 bytes/node)"
        } else {
            "set ledger_store_keys=true — recovery cannot rely on order"
        }
    );

    // --- gate 4: ledger atomicity -----------------------------------------
    // A failing batch must leave neither data nor ledger node behind.
    let bid = "doctor-rollback-probe";
    let _ = neo
        .graph
        .run(
            query(&format!(
                "UNWIND [1,0] AS d
                 CREATE (n:{PROBE} {{v: 1/d}})
                 WITH collect(elementId(n)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId:$bid, eids:eids}})"
            ))
            .param("bid", bid),
        )
        .await;
    let orphan = neo
        .scalar_i64(&format!(
            "MATCH (b:{LEDGER_LABEL} {{batchId:'{bid}'}}) RETURN count(b) AS v"
        ))
        .await
        .unwrap_or(-1);
    report!(
        orphan == 0,
        "failed batch leaves no ledger node",
        format!("ledger nodes after a deliberate failure: {orphan}")
    );

    // --- gate 5: ledger write + lookup round-trip --------------------------
    let bid2 = "doctor-commit-probe";
    let wrote = neo
        .graph
        .run(
            query(&format!(
                "UNWIND range(1,10) AS i
                 CREATE (n:{PROBE} {{i:i}})
                 WITH collect(elementId(n)) AS eids
                 CREATE (:{LEDGER_LABEL} {{batchId:$bid, eids:eids}})"
            ))
            .param("bid", bid2),
        )
        .await
        .is_ok();
    let present = neo.ledger_contains(bid2).await.unwrap_or(false);
    report!(
        wrote && present,
        "committed batch is visible in ledger",
        "marker presence is the commit signal"
    );

    // --- gate 6: markers are cheap to sweep -------------------------------
    // The marker's job ends once the batch is durably recorded locally, so it is
    // deleted. This keeps the ledger proportional to in-flight work rather than
    // to the whole run — see ../PLAN.md §4.
    let swept = neo.delete_markers(&[bid2.to_string()]).await.is_ok()
        && !neo.ledger_contains(bid2).await.unwrap_or(true);
    report!(
        swept,
        "ledger marker can be swept",
        "ledger stays proportional to in-flight batches"
    );

    // --- gate 6: deadlock-free concurrent disjoint writes -------------------
    // The core claim of the owner-grouping strategy: disjoint partitions do not
    // contend. Create two disjoint pairs concurrently and expect no deadlock.
    let a = neo.clone();
    let b = neo.clone();
    let t1 = tokio::spawn(async move {
        a.graph
            .run(query(&format!(
                "UNWIND range(1,200) AS i
                 CREATE (x:{PROBE} {{g:'a',i:i}})-[:_PROBE_REL]->(y:{PROBE} {{g:'a',i:i}})"
            )))
            .await
    });
    let t2 = tokio::spawn(async move {
        b.graph
            .run(query(&format!(
                "UNWIND range(1,200) AS i
                 CREATE (x:{PROBE} {{g:'b',i:i}})-[:_PROBE_REL]->(y:{PROBE} {{g:'b',i:i}})"
            )))
            .await
    });
    let disjoint_ok = matches!(t1.await, Ok(Ok(()))) && matches!(t2.await, Ok(Ok(())));
    report!(
        disjoint_ok,
        "concurrent disjoint writes succeed",
        "owner-grouped partitions should never contend"
    );

    // --- cleanup -----------------------------------------------------------
    neo.graph
        .run(query(&format!("MATCH (n:{PROBE}) DETACH DELETE n")))
        .await
        .ok();
    for b in [bid, bid2] {
        neo.graph
            .run(query(&format!(
                "MATCH (x:{LEDGER_LABEL} {{batchId:'{b}'}}) DETACH DELETE x"
            )))
            .await
            .ok();
    }

    println!("\n{pass} passed, {fail} failed, {note} informational\n");
    if fail > 0 {
        anyhow::bail!("{fail} M0 gate(s) failed — see ../PLAN.md M0");
    }
    Ok(())
}
