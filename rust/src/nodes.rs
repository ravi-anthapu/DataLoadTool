//! Phase 2: load nodes with CREATE, capturing nodeKey -> elementId.
//!
//! Fresh-node CREATE takes no lock another node-creating transaction contends on,
//! so there is no scheduling to do here — one worker pool over all chunks
//! (../PLAN.md §4). The interesting part is the exactly-once protocol.

use crate::config::{Config, NodeSrc};
use crate::control::{Chunk, Control, State};
use crate::idmap::{IdResolver, MemoryResolver};
use crate::config::parse_duration;
use crate::neo::{Neo, Outcome, is_transient, is_unavailable};
use crate::sweeper::Sweeper;
use crate::scan;
use serde_json::Map;
use anyhow::{Result, anyhow};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::Semaphore;

/// One transaction's worth of rows sharing a label set.
struct Group {
    labels: Vec<String>,
    keys: Vec<String>,
    payload: Vec<Value>,
    /// Derived from the chunk id plus the label set, so it is stable across replays.
    batch_id: String,
}

pub async fn run(cfg: &Config) -> Result<()> {
    let ctl = Arc::new(Mutex::new(Control::open(&cfg.path(&cfg.storage.control_db))?));
    let ids = Arc::new(Mutex::new(MemoryResolver::open(
        &cfg.path(&cfg.storage.id_map),
    )?));
    // Stamp this id map so a resolved dataset can be checked against it later.
    let generation = MemoryResolver::generation(&cfg.path(&cfg.storage.id_map))?;
    tracing::debug!("id map generation {generation}");
    crate::incremental::require_fresh_sync(cfg)?;
    let neo = Neo::connect_waiting(cfg).await?;
    if cfg.safety.ledger {
        neo.ensure_ledger_index().await?;
    }

    // Pre-existing indexes are legitimate — the application may already index a
    // primary key on some labels — but they are not free during a bulk load, and
    // a uniqueness constraint can reject an entire batch. Say so up front rather
    // than letting it show up as unexplained slowness.
    let labels: Vec<String> = cfg.nodes.iter().map(|n| n.label.clone()).collect();
    match neo.indexes_on(&labels).await {
        Ok(ix) if !ix.is_empty() => {
            tracing::warn!(
                "{} index/constraint(s) already exist on labels being loaded; \
                 CREATE will maintain them as it writes",
                ix.len()
            );
            for i in &ix {
                tracing::warn!("  {}", i.describe());
            }
        }
        Ok(_) => tracing::debug!("no pre-existing indexes on target labels"),
        Err(e) => tracing::debug!("could not list indexes: {e}"),
    }

    {
        // Snapshot the conditions now: a throughput number read later is
        // meaningless without the server config it was achieved under.
        let g = ctl.lock().unwrap();
        crate::record::capture_server_facts(cfg, &g, &neo).await;
    }

    if cfg.incremental.enabled {
        let g = ids.lock().unwrap();
        let (loaded, pre) = g.count_by_origin();
        tracing::info!(
            "incremental mode — id map holds {} keys ({loaded} loaded, {pre} pre-existing)",
            g.len()
        );
        if !g.is_incremental() {
            tracing::warn!(
                "day1 enabled but the id map is empty. If the graph already has data, \
                 run `dlt sync-ids` first or nothing will be recognised as existing."
            );
        }
    }

    if cfg.incremental.enabled {
        crate::incremental::validate_surrogates(cfg, &ids.lock().unwrap())?;

        // Unindexed labels are never looked up, so every row becomes a new
        // node. That is the intended trade — indexing them to get
        // deduplication costs far more than it saves — but it makes the feed
        // responsible for containing only new rows.
        let model = crate::planner::load_model(cfg)?;
        let always_new: Vec<&str> = cfg
            .nodes
            .iter()
            .filter(|n| !crate::incremental::resolvable(n, &model))
            .map(|n| n.label.as_str())
            .collect();
        if !always_new.is_empty() {
            tracing::warn!(
                "incremental load: {} will not be deduplicated (no index, so not \
                 looked up). Every row becomes a new node — the feed must carry \
                 only new rows for these labels. To change that, set \
                 indexed = true on the source and create the index.",
                always_new.join(", ")
            );
        }
    }

    let todo = { ctl.lock().unwrap().todo("nodes")? };
    if todo.is_empty() {
        tracing::info!("nodes: nothing to do");
        return Ok(());
    }

    let by_label: BTreeMap<String, NodeSrc> = cfg
        .nodes
        .iter()
        .map(|s| (s.label.clone(), s.clone()))
        .collect();

    // With the ledger as the durable record, markers must survive the run.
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
    let total = todo.len();

    // Wave 0 is ordinary labels; wave 1 is bridge labels, which resolve their
    // endpoints from the id map and so cannot start until it is populated.
    // Running them in one pool is what made 4 of 20 bridge chunks fail with
    // "endpoints not in the id map" — a scheduling bug, not a data problem.
    let mut node_waves: BTreeMap<i64, Vec<Chunk>> = BTreeMap::new();
    for c in todo {
        node_waves.entry(c.wave).or_default().push(c);
    }

    let mut ok = 0usize;
    let mut failed = 0usize;

    for (wave, chunks) in node_waves {
        if wave > 0 {
            let mut g = ids.lock().unwrap();
            g.flush()?;
            tracing::info!(
                "node wave {wave} (bridge): {} chunks, id map holds {} keys",
                chunks.len(),
                g.len()
            );
        }

        let sem = Arc::new(Semaphore::new(cfg.concurrency.node_workers));
        let mut tasks = tokio::task::JoinSet::new();

        for chunk in chunks {
            let Some(src) = by_label.get(&chunk.entity).cloned() else {
                tracing::warn!("no [[nodes]] entry for label {}", chunk.entity);
                continue;
            };
            let sem = sem.clone();
            let neo = neo.clone();
            let ctl = ctl.clone();
            let ids = ids.clone();
            let sw = sweeper.clone();
            let retries = cfg.safety.max_retries;
            let trust = trust_ledger;
            let skip_existing = cfg.incremental.enabled && cfg.incremental.skip_existing_nodes;
            let window = parse_duration(&cfg.safety.unavailable_window);
            let probe = parse_duration(&cfg.safety.probe_interval);

            tasks.spawn(async move {
                let _permit = sem.acquire_owned().await.unwrap();
                load_chunk(&neo, &ctl, &ids, &sw, &src, &chunk, retries, window, probe, trust, skip_existing).await
            });
        }

        while let Some(res) = tasks.join_next().await {
            match res {
                Ok(Ok(())) => ok += 1,
                Ok(Err(e)) => {
                    failed += 1;
                    tracing::error!("{e:#}");
                }
                Err(e) => {
                    failed += 1;
                    tracing::error!("task panicked: {e}");
                }
            }
        }

        // A bridge wave cannot succeed if its endpoints did not load.
        if failed > 0 && wave == 0 {
            return Err(anyhow!(
                "{failed} chunk(s) failed in node wave 0; not starting the bridge wave"
            ));
        }
    }

    let swept = match Arc::try_unwrap(sweeper) {
        Ok(s) => s.finish().await,
        Err(_) => 0,
    };
    if swept > 0 {
        tracing::info!("swept {swept} committed ledger markers");
    }

    {
        let mut g = ids.lock().unwrap();
        g.flush()?;
        tracing::info!(
            "nodes: {ok}/{total} chunks committed, {failed} failed, id map holds {} keys",
            g.len()
        );
    }
    if failed > 0 {
        return Err(anyhow!("{failed} node chunk(s) did not commit"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn load_chunk(
    neo: &Neo,
    ctl: &Arc<Mutex<Control>>,
    ids: &Arc<Mutex<MemoryResolver>>,
    sweeper: &Sweeper,
    src: &NodeSrc,
    chunk: &Chunk,
    max_retries: usize,
    window: std::time::Duration,
    probe: std::time::Duration,
    trust_ledger: bool,
    skip_existing: bool,
) -> Result<()> {
    // A bridge label is created together with both of its relationships and
    // never enters the id map, so it takes a separate path.
    if src.bridge.is_some() {
        return load_bridge_chunk(neo, ctl, ids, sweeper, src, chunk, max_retries, window, probe)
            .await;
    }

    // The chunk's byte range is re-readable, so the groups below are identical to
    // whatever a previous attempt produced. That is what makes ledger recovery work.
    let rows = scan::read_chunk(&chunk.file, chunk.start_off, chunk.end_off)?;
    let mut groups = build_groups(src, &rows, &chunk.batch_id)?;

    // Day-1: a key already in the map is already in the graph. Dropping those
    // rows is what makes re-running an overlapping feed idempotent.
    //
    // Note this makes batch *content* depend on map state while batch
    // *identity* stays (file, offsets). That is still deterministic on replay,
    // because the map is persisted — but running `sync-ids` between a failure
    // and its retry can change what a replayed batch contains. The ledger
    // still prevents double-commit; only the skip set can shift.
    if skip_existing {
        let g = ids.lock().unwrap();
        let mut dropped = 0usize;
        for grp in groups.iter_mut() {
            let keep: Vec<bool> = grp.keys.iter().map(|k| !g.contains(k)).collect();
            if keep.iter().all(|k| *k) {
                continue;
            }
            dropped += keep.iter().filter(|k| !**k).count();
            let mut it = keep.iter();
            grp.payload.retain(|_| *it.next().unwrap());
            let mut it2 = keep.iter();
            grp.keys.retain(|_| *it2.next().unwrap());
        }
        if dropped > 0 {
            tracing::debug!("{}: skipped {dropped} node(s) already present", src.label);
        }
        groups.retain(|g| !g.keys.is_empty());
        if groups.is_empty() {
            ctl.lock().unwrap().set_state(&chunk.batch_id, State::Committed, None)?;
            return Ok(());
        }
    }

    for g in &groups {
        // An attempt that ended INFLIGHT or UNKNOWN has an unknown fate. Ask the
        // ledger before doing anything else: replaying a committed CREATE is the
        // one unrecoverable mistake here.
        // Normally only an indeterminate batch needs asking. When the ledger is
        // the durable record, ask every time — the local state may be a fresh
        // database that knows nothing about a load that already ran.
        if (trust_ledger || matches!(chunk.state, State::Inflight | State::Unknown))
            && neo.ledger
            && neo.ledger_contains(&g.batch_id).await?
        {
            // The marker is present, so the transaction committed. Node markers
            // carry their ids, so the mapping comes straight back.
            match neo.ledger_ids(&g.batch_id).await? {
                Some(eids) if eids.len() == g.keys.len() => {
                    tracing::info!(
                        "recovered committed batch {} ({} nodes) from ledger",
                        &g.batch_id[..8],
                        eids.len()
                    );
                    record(ids, &g.keys, &eids)?;
                    ids.lock().unwrap().flush()?;
                    sweeper.sweep(&g.batch_id);
                    continue;
                }
                _ if ids.lock().unwrap().contains(&g.keys[0]) => {
                    // Mapping already durable; the sweep just had not caught up.
                    sweeper.sweep(&g.batch_id);
                    continue;
                }
                _ => {
                    return Err(anyhow!(
                        "batch {} committed but its marker carries no usable id array \
                         ({} nodes in {}). This only happens if the batch ran with \
                         safety.ledger_store_ids = false.",
                        &g.batch_id[..8],
                        g.keys.len(),
                        chunk.file
                    ));
                }
            }
        }

        let mut attempt = 0usize;
        loop {
            attempt += 1;
            // Durable INFLIGHT *before* the request leaves: no window where a
            // batch is in flight but unrecorded.
            ctl.lock().unwrap().mark_inflight(&chunk.batch_id)?;

            match neo
                .write_nodes(&g.labels, g.payload.clone(), &g.batch_id)
                .await
            {
                Outcome::Committed(eids) => {
                    if eids.len() != g.keys.len() {
                        ctl.lock().unwrap().set_state(
                            &chunk.batch_id,
                            State::Unknown,
                            Some("returned id count != row count"),
                        )?;
                        return Err(anyhow!(
                            "{}: returned {} ids for {} rows",
                            chunk.file,
                            eids.len(),
                            g.keys.len()
                        ));
                    }
                    record(ids, &g.keys, &eids)?;
                    // Flush before sweeping: the marker may only be deleted once
                    // the mapping is durable locally.
                    ids.lock().unwrap().flush()?;
                    ctl.lock().unwrap().set_state(&chunk.batch_id, State::Committed, None)?;
                    sweeper.sweep(&g.batch_id);
                    break;
                }
                Outcome::Failed(e) => {
                    ctl.lock()
                        .unwrap()
                        .set_state(&chunk.batch_id, State::Failed, Some(&e))?;
                    return Err(anyhow!("{}: batch failed: {e}", chunk.file));
                }
                Outcome::Indeterminate(e) => {
                    ctl.lock()
                        .unwrap()
                        .set_state(&chunk.batch_id, State::Unknown, Some(&e))?;

                    // Server unavailability is an infrastructure event, not a
                    // batch failure: wait it out without spending retries.
                    if is_unavailable(&e) {
                        attempt -= 1;
                        if !neo
                            .wait_until_available(window, probe, "node batch")
                            .await
                        {
                            return Err(anyhow!("{}: server unreachable: {e}", chunk.file));
                        }
                        continue;
                    }
                    if attempt > max_retries || !is_transient(&e) {
                        return Err(anyhow!("{}: giving up after {attempt}: {e}", chunk.file));
                    }
                    // Unknown fate: resolve against the ledger rather than
                    // blindly retrying.
                    if neo.ledger
                        && let Some(eids) = neo.ledger_ids(&g.batch_id).await?
                        && eids.len() == g.keys.len()
                    {
                        record(ids, &g.keys, &eids)?;
                        ids.lock().unwrap().flush()?;
                        ctl.lock().unwrap().set_state(&chunk.batch_id, State::Committed, None)?;
                        sweeper.sweep(&g.batch_id);
                        break;
                    }
                    let backoff = 50u64 * (1 << attempt.min(6));
                    tokio::time::sleep(std::time::Duration::from_millis(backoff)).await;
                }
            }
        }
    }

    ctl.lock()
        .unwrap()
        .set_state(&chunk.batch_id, State::Committed, None)?;
    Ok(())
}

fn record(ids: &Arc<Mutex<MemoryResolver>>, keys: &[String], eids: &[String]) -> Result<()> {
    let mut g = ids.lock().unwrap();
    for (k, e) in keys.iter().zip(eids.iter()) {
        g.put(k, e);
    }
    Ok(())
}

/// Group a chunk's rows by label set so each transaction can use static labels.
/// Deterministic: groups are ordered by label set and rows keep file order.
fn build_groups(src: &NodeSrc, rows: &[Value], chunk_batch_id: &str) -> Result<Vec<Group>> {
    let mut buckets: BTreeMap<String, (Vec<String>, Vec<String>, Vec<Value>)> = BTreeMap::new();

    for (i, row) in rows.iter().enumerate() {
        let key = row
            .get(&src.key_field)
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("row {i}: missing string field {}", src.key_field))?
            .to_string();

        let mut labels = vec![src.label.clone()];
        if let Some(f) = &src.additional_labels_field
            && let Some(arr) = row.get(f).and_then(|v| v.as_array())
        {
            let mut extra: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
            extra.sort();
            labels.extend(extra);
        }
        labels.dedup();

        let mut props = row.get(&src.props_field).cloned().unwrap_or(json!({}));
        // Materialise the business key on the node so a key index can be built
        // after the load — the prerequisite for Day-1 incremental (../PLAN.md §9).
        if src.store_key {
            if !props.is_object() {
                props = json!({});
            }
            if let Some(o) = props.as_object_mut() {
                o.insert(src.key_prop().to_string(), json!(key));
            }
        }
        let gk = labels.join("\u{1}");
        let e = buckets
            .entry(gk)
            .or_insert_with(|| (labels.clone(), Vec::new(), Vec::new()));
        e.1.push(key);
        e.2.push(json!({ "props": props }));
    }

    Ok(buckets
        .into_iter()
        .map(|(gk, (labels, keys, payload))| {
            // Stable per (chunk, label set) so a replay produces the same id.
            let mut h = blake3::Hasher::new();
            h.update(chunk_batch_id.as_bytes());
            h.update(b"\0");
            h.update(gk.as_bytes());
            Group {
                labels,
                keys,
                payload,
                batch_id: h.finalize().to_hex()[..32].to_string(),
            }
        })
        .collect())
}


/// Load one chunk of a bridge label: node + both relationships per row.
#[allow(clippy::too_many_arguments)]
async fn load_bridge_chunk(
    neo: &Neo,
    ctl: &Arc<Mutex<Control>>,
    ids: &Arc<Mutex<MemoryResolver>>,
    sweeper: &Sweeper,
    src: &NodeSrc,
    chunk: &Chunk,
    max_retries: usize,
    window: std::time::Duration,
    probe: std::time::Duration,
) -> Result<()> {
    let b = src.bridge.as_ref().expect("checked by caller");

    // Nothing from this batch lands in the id map, so an already-committed batch
    // needs no reconstruction at all — the marker alone settles it.
    if matches!(chunk.state, State::Inflight | State::Unknown)
        && neo.ledger
        && neo.ledger_contains(&chunk.batch_id).await?
    {
        tracing::info!("batch {} already committed", &chunk.batch_id[..8]);
        ctl.lock()
            .unwrap()
            .set_state(&chunk.batch_id, State::Committed, None)?;
        sweeper.sweep(&chunk.batch_id);
        return Ok(());
    }

    let header = scan::csv_header(&chunk.file)?;
    let col = |name: &str| -> Result<usize> {
        header
            .iter()
            .position(|h| h == name)
            .ok_or_else(|| anyhow!("{}: no column `{name}` (have {:?})", chunk.file, header))
    };
    let i_start = col(&b.start_column)?;
    let i_end = col(&b.end_column)?;
    let prop_idx: Vec<(String, String, usize)> = b
        .props
        .iter()
        .map(|(k, ty)| col(k).map(|i| (k.clone(), ty.clone(), i)))
        .collect::<Result<_>>()?;

    let raw = scan::read_csv_chunk(&chunk.file, chunk.start_off, chunk.end_off)?;
    let mut payload = Vec::with_capacity(raw.len());
    let mut unresolved = 0usize;

    {
        let g = ids.lock().unwrap();
        for r in &raw {
            let sk = format!("{}{}", b.start_prefix, r.get(i_start).map(|s| s.as_str()).unwrap_or(""));
            let ek = format!("{}{}", b.end_prefix, r.get(i_end).map(|s| s.as_str()).unwrap_or(""));
            let (Some(sid), Some(eid)) = (g.get(&sk), g.get(&ek)) else {
                unresolved += 1;
                continue;
            };
            let mut props = Map::new();
            for (name, ty, i) in &prop_idx {
                let Some(v) = r.get(*i) else { continue };
                if v.is_empty() {
                    continue; // absent, not null
                }
                let jv = match ty.as_str() {
                    "long" => v.parse::<i64>().map(Value::from).unwrap_or(Value::String(v.clone())),
                    "double" => v.parse::<f64>().map(Value::from).unwrap_or(Value::String(v.clone())),
                    "boolean" => Value::from(v == "true" || v == "1"),
                    _ => Value::String(v.clone()),
                };
                props.insert(name.clone(), jv);
            }
            payload.push(json!({"s": sid, "e": eid, "props": Value::Object(props)}));
        }
    }

    if unresolved > 0 {
        return Err(anyhow!(
            "{}: {unresolved} of {} rows reference endpoints not in the id map — \
             load the endpoint labels first",
            chunk.file,
            raw.len()
        ));
    }

    let mut attempt = 0usize;
    loop {
        attempt += 1;
        ctl.lock().unwrap().mark_inflight(&chunk.batch_id)?;

        match neo
            .write_bridge(&src.label, &b.start_rel, &b.end_rel, payload.clone(), &chunk.batch_id)
            .await
        {
            Outcome::Committed(eids) => {
                if eids.len() != payload.len() {
                    ctl.lock()
                        .unwrap()
                        .set_state(&chunk.batch_id, State::Committed, None)?;
                    return Err(anyhow!(
                        "{}: created {} of {} bridge nodes — endpoints missing from the database",
                        src.label,
                        eids.len(),
                        payload.len()
                    ));
                }
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Committed, None)?;
                sweeper.sweep(&chunk.batch_id);
                return Ok(());
            }
            Outcome::Failed(e) => {
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Failed, Some(&e))?;
                return Err(anyhow!("{}: batch failed: {e}", src.label));
            }
            Outcome::Indeterminate(e) => {
                ctl.lock()
                    .unwrap()
                    .set_state(&chunk.batch_id, State::Unknown, Some(&e))?;
                if is_unavailable(&e) {
                    attempt -= 1;
                    if !neo.wait_until_available(window, probe, "bridge batch").await {
                        return Err(anyhow!("{}: server unreachable: {e}", src.label));
                    }
                    continue;
                }
                if attempt > max_retries || !is_transient(&e) {
                    return Err(anyhow!("{}: giving up after {attempt}: {e}", src.label));
                }
                if neo.ledger && neo.ledger_contains(&chunk.batch_id).await? {
                    ctl.lock()
                        .unwrap()
                        .set_state(&chunk.batch_id, State::Committed, None)?;
                    sweeper.sweep(&chunk.batch_id);
                    return Ok(());
                }
                let backoff = 50u64 * (1 << attempt.min(6));
                tokio::time::sleep(std::time::Duration::from_millis(backoff)).await;
            }
        }
    }
}
