//! Phase 4: load relationships, wave by wave.
//!
//! Scheduling rule (../PLAN.md §7): waves run in sequence; partitions within a wave
//! run concurrently; batches *within* a partition run sequentially. The last part
//! matters — a partition is the unit of disjointness, so two batches of the same
//! partition may well touch the same owner and must not overlap.

use crate::config::Config;
use crate::control::{Chunk, Control, State};
use crate::config::parse_duration;
use crate::neo::{Neo, Outcome, is_transient, is_unavailable};
use crate::sweeper::Sweeper;
use crate::parquet_io;
use crate::scan;
use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

pub async fn run(cfg: &Config) -> Result<()> {
    let ctl = Arc::new(Mutex::new(Control::open(&cfg.path(&cfg.storage.control_db))?));
    crate::incremental::require_fresh_sync(cfg)?;
    let neo = Neo::connect_waiting(cfg).await?;
    if cfg.safety.ledger {
        neo.ensure_ledger_index().await?;
    }

    let todo = { ctl.lock().unwrap().todo("rels")? };
    if todo.is_empty() {
        tracing::info!("rels: nothing to do (run `dlt resolve` first?)");
        return Ok(());
    }

    // Catch a stale resolved dataset before writing anything. Sampling one
    // chunk is enough: if the node ids in it are not in the database, the whole
    // dataset was resolved against a different load.
    if let Some(first) = todo.first() {
        let sample = if parquet_io::is_parquet(&first.file) {
            parquet_io::read_rows(&first.file, first.start_off as i64, 5)?
        } else {
            scan::read_chunk(&first.file, first.start_off, first.end_off)?
                .into_iter()
                .take(5)
                .collect()
        };
        let ids: Vec<String> = sample
            .iter()
            .filter_map(|r| r.get("s").and_then(|v| v.as_str()).map(String::from))
            .collect();
        if !ids.is_empty() {
            let found = neo.count_by_element_ids(&ids).await.unwrap_or(-1);
            if found == 0 {
                return Err(anyhow!(
                    "resolved data looks stale: none of {} sampled node ids exist in \
                     the database. Re-run `resolve` (or `import-resolved`) against the \
                     current id map.",
                    ids.len()
                ));
            }
        }
    }

    // wave -> partition -> chunks (in file order)
    let mut waves: BTreeMap<i64, BTreeMap<i64, Vec<Chunk>>> = BTreeMap::new();
    for c in todo {
        waves
            .entry(c.wave)
            .or_default()
            .entry(c.partition)
            .or_default()
            .push(c);
    }

    let trust_ledger = cfg.safety.recover_from_ledger;
    if trust_ledger {
        tracing::info!(
            "recover_from_ledger: markers retained, every batch checked against the ledger"
        );
    }
    let sweeper = Arc::new(Sweeper::start(
        neo.clone(),
        cfg.safety.ledger_sweep_every,
        !trust_ledger,
    ));
    let mut total_ok = 0usize;
    let mut total_failed = 0usize;

    for (wave, partitions) in waves {
        let n_chunks: usize = partitions.values().map(|v| v.len()).sum();
        tracing::info!(
            "wave {wave}: {} partitions, {n_chunks} batches, {} concurrent",
            partitions.len(),
            cfg.concurrency.rel_workers
        );

        let sem = Arc::new(Semaphore::new(cfg.concurrency.rel_workers));
        // Chain definitions are needed inside the spawned tasks; lift them out
        // of `cfg` so the tasks do not have to borrow it.
        let chains: Arc<HashMap<String, crate::config::ChainCfg>> = Arc::new(
            cfg.nodes
                .iter()
                .filter_map(|n| n.chain.clone().map(|c| (n.label.clone(), c)))
                .collect(),
        );
        let mut tasks = tokio::task::JoinSet::new();

        for (_part, chunks) in partitions {
            let sem = sem.clone();
            let neo = neo.clone();
            let ctl = ctl.clone();
            let sw = sweeper.clone();
            let chains = chains.clone();
            let retries = cfg.safety.max_retries;
            let skip_missing = cfg.safety.on_dangling_rel == "skip";
            let trust = trust_ledger;
            let window = parse_duration(&cfg.safety.unavailable_window);
            let probe = parse_duration(&cfg.safety.probe_interval);

            tasks.spawn(async move {
                let _permit = sem.acquire_owned().await.unwrap();
                let mut ok = 0usize;
                let mut failed = 0usize;
                // Sequential within the partition — see the module comment.
                for c in chunks {
                    match load_chunk(&chains, &neo, &ctl, &sw, &c, retries, skip_missing, window, probe, trust).await {
                        Ok(()) => ok += 1,
                        Err(e) => {
                            failed += 1;
                            tracing::error!("{e:#}");
                        }
                    }
                }
                (ok, failed)
            });
        }

        while let Some(res) = tasks.join_next().await {
            match res {
                Ok((ok, failed)) => {
                    total_ok += ok;
                    total_failed += failed;
                }
                Err(e) => {
                    total_failed += 1;
                    tracing::error!("task panicked: {e}");
                }
            }
        }
    }

    let swept = match Arc::try_unwrap(sweeper) {
        Ok(s) => s.finish().await,
        Err(_) => 0,
    };
    if swept > 0 {
        tracing::info!("swept {swept} committed ledger markers");
    }
    tracing::info!("rels: {total_ok} batches committed, {total_failed} failed");
    if total_failed > 0 {
        return Err(anyhow!("{total_failed} relationship batch(es) did not commit"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn load_chunk(
    chains: &HashMap<String, crate::config::ChainCfg>,
    neo: &Neo,
    ctl: &Arc<Mutex<Control>>,
    sweeper: &Sweeper,
    chunk: &Chunk,
    max_retries: usize,
    skip_missing: bool,
    window: std::time::Duration,
    probe: std::time::Duration,
    trust_ledger: bool,
) -> Result<()> {
    let (rel_type, has_props, merge) = split_entity(&chunk.entity);

    // Same recovery rule as the node phase: an unknown fate is resolved against
    // the ledger, never guessed at.
    // Relationships have no mapping to rebuild, so marker presence is the entire
    // answer — which is why rel markers never carry an id array.
    if (trust_ledger || matches!(chunk.state, State::Inflight | State::Unknown))
        && neo.ledger
        && neo.ledger_contains(&chunk.batch_id).await?
    {
        tracing::info!(
            "batch {} already committed; recovered from ledger",
            &chunk.batch_id[..8]
        );
        ctl.lock()
            .unwrap()
            .set_state(&chunk.batch_id, State::Committed, None)?;
        sweeper.sweep(&chunk.batch_id);
        return Ok(());
    }

    // Spark-produced chunks are Parquet row ranges; locally-resolved ones are
    // JSONL byte ranges. Both are deterministically re-readable.
    let rows = if parquet_io::is_parquet(&chunk.file) {
        parquet_io::read_rows(
            &chunk.file,
            chunk.start_off as i64,
            (chunk.end_off - chunk.start_off) as i64,
        )?
    } else {
        scan::read_chunk(&chunk.file, chunk.start_off, chunk.end_off)?
    };
    // Chain anchors are not edge rows: they carry {owner, head, tail} and drive
    // a pointer move rather than a CREATE, so they pass through untouched.
    let is_anchor = rel_type.starts_with(crate::chain::ANCHOR);
    let payload: Vec<Value> = rows
        .iter()
        .map(|r| {
            if is_anchor {
                r.clone()
            } else if has_props {
                json!({"s": r.get("s"), "e": r.get("e"), "props": r.get("props").cloned().unwrap_or(json!({}))})
            } else {
                json!({"s": r.get("s"), "e": r.get("e")})
            }
        })
        .collect();

    let mut attempt = 0usize;
    loop {
        attempt += 1;
        ctl.lock().unwrap().mark_inflight(&chunk.batch_id)?;

        // MERGE only where resolve proved both endpoints pre-date this run.
        let outcome = if merge {
            neo.merge_rels(&rel_type, payload.clone(), &chunk.batch_id, has_props).await
        } else if let Some(label) = rel_type.strip_prefix(crate::chain::ANCHOR) {
            let Some(ch) = chains.get(label) else {
                return Err(anyhow!("{label}: chain anchors resolved but no [nodes.chain]"));
            };
            neo.write_chain_anchor(
                &ch.next,
                ch.first.as_deref(),
                ch.latest.as_deref(),
                payload.clone(),
                &chunk.batch_id,
            )
            .await
        } else {
            neo.write_rels(&rel_type, payload.clone(), &chunk.batch_id, has_props).await
        };
        match outcome {
            Outcome::Committed(eids) => {
                // The batch committed either way, so it must be recorded as such
                // and never replayed. But a short count means some `MATCH` found
                // nothing, and that is not a warning-level event: resolve already
                // filtered dangling rows, so every row here should match. A
                // mismatch means the resolved data and the database have diverged
                // — typically stale resolved output against reloaded nodes.
                // Silently loading a fraction of the relationships is worse than
                // failing, so the run fails.
                let short = payload.len().saturating_sub(eids.len());
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Committed, None)?;
                sweeper.sweep(&chunk.batch_id);

                if short > 0 && merge {
                    // Expected: MERGE returns the existing relationship, and a
                    // pre-existing one is not newly created.
                    tracing::debug!(
                        "{rel_type}: {} of {} relationships already existed",
                        short, payload.len()
                    );
                } else if short > 0 && skip_missing {
                    tracing::warn!(
                        "{rel_type}: created {} of {} (on_dangling_rel=skip)",
                        eids.len(),
                        payload.len()
                    );
                } else if short > 0 && is_anchor {
                    return Err(anyhow!(
                        "{rel_type}: {short} of {} chain owners not found in the \
                         database. The id map references owners that are not there; \
                         re-run `sync-ids` and `resolve`.",
                        payload.len()
                    ));
                } else if short > 0 {
                    return Err(anyhow!(
                        "{rel_type}: created only {} of {} relationships — {short} \
                         endpoint(s) not found. The resolved data references node ids \
                         that are not in the database; re-run `resolve` (or \
                         `import-resolved`) against the current id map.",
                        eids.len(),
                        payload.len()
                    ));
                }
                return Ok(());
            }
            Outcome::Failed(e) => {
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Failed, Some(&e))?;
                return Err(anyhow!("{rel_type}: batch failed: {e}"));
            }
            Outcome::Indeterminate(e) => {
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Unknown, Some(&e))?;

                // A server that is gone is not the batch's fault, so it does
                // not consume the batch's retry budget. Wait for it to return.
                if is_unavailable(&e) {
                    attempt -= 1;
                    if !neo
                        .wait_until_available(window, probe, &format!("{rel_type} batch"))
                        .await
                    {
                        return Err(anyhow!("{rel_type}: server unreachable: {e}"));
                    }
                    continue;
                }
                if attempt > max_retries || !is_transient(&e) {
                    return Err(anyhow!("{rel_type}: giving up after {attempt}: {e}"));
                }
                if neo.ledger && neo.ledger_contains(&chunk.batch_id).await? {
                    ctl.lock()
                        .unwrap()
                        .set_state(&chunk.batch_id, State::Committed, None)?;
                    sweeper.sweep(&chunk.batch_id);
                    return Ok(());
                }
                // Deadlocks are expected on shared-facing types; back off and
                // retry rather than treating them as terminal.
                let backoff = 50u64 * (1 << attempt.min(6));
                tokio::time::sleep(std::time::Duration::from_millis(backoff)).await;
            }
        }
    }
}

/// `entity` is "TYPE\u{1}p" or "TYPE\u{1}n" — the property shape decided at resolve
/// time so the loader does not have to re-inspect the data.
fn split_entity(entity: &str) -> (String, bool, bool) {
    match entity.split_once('\u{1}') {
        // flag is "p"/"n" for property shape, optionally suffixed "m" for MERGE
        Some((t, flag)) => (t.to_string(), flag.starts_with('p'), flag.ends_with('m')),
        None => (entity.to_string(), true, false),
    }
}
