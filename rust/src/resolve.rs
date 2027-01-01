//! Phase 3: resolve relationship endpoint keys to elementIds, partition, sort.
//!
//! ../PLAN.md §6 specifies Parquet here; this slice writes JSONL so the
//! intermediate stays inspectable while the pipeline is being validated. The
//! shape is the same: one directory per type, one file per partition, rows sorted
//! to give a consistent lock-acquisition order.

use crate::config::Config;
use crate::control::{Chunk, Control, State, batch_id};
use crate::idmap::{IdResolver, MemoryResolver, Origin};
use crate::planner::{self, PartitionBy};
use crate::parquet_io;
use crate::scan;
use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufWriter, Write};

pub fn run(cfg: &Config) -> Result<()> {
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    let ids = MemoryResolver::open(&cfg.path(&cfg.storage.id_map))?;
    if ids.len() == 0 {
        return Err(anyhow!("id map is empty — run `dlt load-nodes` first"));
    }
    let model = planner::load_model(cfg)?;
    let plans = planner::plan(cfg, &model);

    // key -> owning root key. A node with no declared owner is its own root, so
    // absence from this map is meaningful rather than an error.
    let owners = build_owner_map(cfg)?;

    let out_root = cfg.path(&cfg.storage.resolved_dir);
    std::fs::create_dir_all(&out_root).ok();

    // Resolved chunks are regenerated from scratch each run; the node id map and
    // the Neo4j ledger are what carry state across runs, not this intermediate.
    ctl.clear_phase("rels")?;

    let mut grand_total = 0i64;
    let mut grand_dangling = 0i64;

    for tp in &plans {
        let Some(src) = cfg
            .relationships
            .iter()
            .find(|r| r.rel_type == tp.rel_type)
            .cloned()
        else {
            continue;
        };

        let np = tp.partitions.max(1) as usize;
        // Separate buckets per write mode: a batch must be all-CREATE or
        // all-MERGE, never a mix.
        let mut parts: Vec<Vec<(String, String, Value)>> = vec![Vec::new(); np];
        let mut parts_merge: Vec<Vec<(String, String, Value)>> = vec![Vec::new(); np];
        let mut dangling = 0i64;
        let mut has_props = false;
        let (mut n_create, mut n_merge) = (0i64, 0i64);
        let day1 = cfg.incremental.enabled && cfg.incremental.merge_existing_pairs;
        let declared = model.rel(&tp.rel_type).and_then(|r| r.cardinality.clone());
        let unique_pair = declared.as_deref() == Some("unique_pair");
        // On Day-1 an undeclared cardinality is not a neutral default: it means
        // CREATE, which duplicates every relationship that already exists.
        // Observed in testing — FIRST_ENCOUNTER had no `cardinality` and a
        // re-run produced 3,000 duplicate pairs in silence.
        if day1 && declared.is_none() {
            tracing::warn!(
                "{}: no `cardinality` declared in the model. Day-1 will CREATE these, \
                 duplicating any that already exist. Declare \"unique_pair\" if at most \
                 one may connect a given pair, or \"multi\" to confirm duplicates are \
                 intended.",
                tp.rel_type
            );
        }

        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            let rows = scan::read_chunk(&file, 0, len)?;

            for row in &rows {
                let sk = row.get(&src.start_field).and_then(|v| v.as_str());
                let ek = row.get(&src.end_field).and_then(|v| v.as_str());
                let (Some(sk), Some(ek)) = (sk, ek) else {
                    dangling += 1;
                    continue;
                };
                let (Some(sid), Some(eid)) = (ids.get(sk), ids.get(ek)) else {
                    dangling += 1;
                    continue;
                };

                let props = row.get(&src.props_field).cloned().unwrap_or(json!({}));
                if props.as_object().map(|o| !o.is_empty()).unwrap_or(false) {
                    has_props = true;
                }

                // Day-1 routing. A relationship can only pre-exist if BOTH
                // endpoints pre-date this run and the type is unique per pair.
                // If either end was created moments ago, CREATE is provably
                // safe and a MERGE would be wasted work — which is the rule the
                // original brief stated and the reason this is cheap.
                let may_exist = day1
                    && unique_pair
                    && ids.origin(sk) == Some(Origin::PreExisting)
                    && ids.origin(ek) == Some(Origin::PreExisting);
                if may_exist {
                    n_merge += 1;
                } else {
                    n_create += 1;
                }

                // The partition key is what makes workers disjoint.
                let pk: String = match tp.partition_by {
                    PartitionBy::Owner => {
                        // Either endpoint resolves to the same root for an owned
                        // type, so the start side is enough.
                        owners.get(sk).cloned().unwrap_or_else(|| sk.to_string())
                    }
                    PartitionBy::Start => sid.to_string(),
                    PartitionBy::End => eid.to_string(),
                };
                let idx = (hash64(&pk) % np as u64) as usize;
                if may_exist {
                    parts_merge[idx].push((sid.to_string(), eid.to_string(), props));
                } else {
                    parts[idx].push((sid.to_string(), eid.to_string(), props));
                }
            }
        }

        if dangling > 0 {
            grand_dangling += dangling;
            let msg = format!("{}: {dangling} dangling relationship rows", tp.rel_type);
            match cfg.safety.on_dangling_rel.as_str() {
                "fail" => return Err(anyhow!("{msg} (on_dangling_rel=fail)")),
                "skip" => tracing::debug!("{msg} (skipped)"),
                _ => tracing::warn!("{msg} (rejected)"),
            }
        }

        let dir = out_root.join(&tp.rel_type);
        std::fs::create_dir_all(&dir)?;
        let mut written = 0i64;

        // mode "c" = CREATE, "m" = MERGE. Encoded in the filename and in the
        // chunk entity so the loader never has to re-inspect the data.
        for (mode, buckets) in [("c", &mut parts), ("m", &mut parts_merge)] {
            for (i, rows) in buckets.iter_mut().enumerate() {
                if rows.is_empty() {
                    continue;
                }
                // Consistent global lock-acquisition order: always touch the
                // lower element id first. Same sort that makes batches
                // reproducible.
                rows.sort_by(|a, b| {
                    let ka = if a.0 <= a.1 { (&a.0, &a.1) } else { (&a.1, &a.0) };
                    let kb = if b.0 <= b.1 { (&b.0, &b.1) } else { (&b.1, &b.0) };
                    ka.cmp(&kb)
                });

                let path = dir.join(format!("part-{mode}-{i:05}.jsonl"));
                let mut w = BufWriter::new(
                    File::create(&path).with_context(|| format!("creating {}", path.display()))?,
                );
                for (s, e, p) in rows.iter() {
                    let line = json!({"s": s, "e": e, "props": p});
                    writeln!(w, "{line}")?;
                }
                w.flush()?;
                written += rows.len() as i64;

                register_chunks(
                    cfg, &ctl, &tp.rel_type, &path.to_string_lossy(),
                    tp.wave, i as i64, has_props, mode == "m",
                )?;
            }
        }

        grand_total += written;
        tracing::info!(
            "{}: resolved {written} rows into {} partitions (wave {}, by {}){}",
            tp.rel_type,
            parts.iter().filter(|p| !p.is_empty()).count()
                + parts_merge.iter().filter(|p| !p.is_empty()).count(),
            tp.wave,
            tp.partition_by,
            if n_merge > 0 {
                format!(" — {n_create} CREATE, {n_merge} MERGE (both endpoints pre-existing)")
            } else {
                String::new()
            }
        );
    }

    // Derived chains come last: the anchor wave runs after every ordinary
    // relationship type, so a chain's spine is complete before its pointer moves.
    let anchor_wave = plans.iter().map(|p| p.wave).max().unwrap_or(0) + 1;
    grand_total += crate::chain::derive(cfg, &ctl, &ids, &out_root, anchor_wave)?;

    tracing::info!("resolve complete: {grand_total} rows, {grand_dangling} dangling");
    Ok(())
}

/// Split one resolved partition file into load batches.
pub(crate) fn register_chunks(
    cfg: &Config,
    ctl: &Control,
    rel_type: &str,
    file: &str,
    wave: i64,
    partition: i64,
    has_props: bool,
    merge: bool,
) -> Result<()> {
    use std::io::{BufRead, BufReader};
    let f = File::open(file)?;
    let mut reader = BufReader::with_capacity(1 << 20, f);
    let mut offset: u64 = 0;
    let mut start: u64 = 0;
    let mut rows: i64 = 0;
    let mut line = Vec::new();

    // `entity` carries the property shape so the loader can pick the
    // property-less fast path without re-reading the data.
    let entity = format!(
        "{rel_type}\u{1}{}{}",
        if has_props { "p" } else { "n" },
        if merge { "m" } else { "" }
    );

    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        offset += n as u64;
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        rows += 1;
        if rows as usize >= cfg.batching.rel_batch_rows {
            put(cfg, ctl, &entity, file, start, offset, rows, wave, partition)?;
            start = offset;
            rows = 0;
        }
    }
    if rows > 0 {
        put(cfg, ctl, &entity, file, start, offset, rows, wave, partition)?;
    }
    Ok(())
}

/// Register anchor rows. One row per owner and one statement per batch, so
/// these are deliberately small — `rel_batch_rows` would make a single
/// transaction hold thousands of pointer moves.
pub(crate) fn register_anchor_chunks(
    cfg: &Config,
    ctl: &Control,
    entity: &str,
    file: &str,
    wave: i64,
    partition: i64,
) -> Result<()> {
    use std::io::{BufRead, BufReader};
    let mut reader = BufReader::with_capacity(1 << 20, File::open(file)?);
    let cap = cfg.batching.rel_batch_rows.min(500);
    let (mut offset, mut start, mut rows) = (0u64, 0u64, 0i64);
    let mut line = Vec::new();
    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        offset += n as u64;
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        rows += 1;
        if rows as usize >= cap {
            put(cfg, ctl, entity, file, start, offset, rows, wave, partition)?;
            start = offset;
            rows = 0;
        }
    }
    if rows > 0 {
        put(cfg, ctl, entity, file, start, offset, rows, wave, partition)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn put(
    cfg: &Config,
    ctl: &Control,
    entity: &str,
    file: &str,
    start: u64,
    end: u64,
    rows: i64,
    wave: i64,
    partition: i64,
) -> Result<()> {
    ctl.put_chunk(&Chunk {
        batch_id: batch_id(&cfg.run.name, "rels", file, start, end),
        phase: "rels".into(),
        entity: entity.into(),
        file: file.into(),
        start_off: start,
        end_off: end,
        rows,
        state: State::Pending,
        attempts: 0,
        wave,
        partition,
    })
}

/// Read every node source that declares an `owner_field` and build key -> owner.
fn build_owner_map(cfg: &Config) -> Result<HashMap<String, String>> {
    let mut map = HashMap::new();
    for src in &cfg.nodes {
        let Some(of) = &src.owner_field else { continue };
        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            for row in scan::read_chunk(&file, 0, len)? {
                let (Some(k), Some(o)) = (
                    row.get(&src.key_field).and_then(|v| v.as_str()),
                    row.get(of).and_then(|v| v.as_str()),
                ) else {
                    continue;
                };
                map.insert(k.to_string(), o.to_string());
            }
        }
    }
    if !map.is_empty() {
        tracing::info!("owner map: {} nodes carry an ownerKey", map.len());
    }
    Ok(map)
}

pub(crate) fn hash64(s: &str) -> u64 {
    let h = blake3::hash(s.as_bytes());
    u64::from_le_bytes(h.as_bytes()[..8].try_into().unwrap())
}


/// Register Spark-produced resolved Parquet as loadable chunks.
///
/// Implements the writer side of the handoff contract in ../../spark/PLAN.md §3.
/// Wave and partition come from the directory layout Spark wrote, so the
/// scheduling decided during resolve survives the handoff intact.
pub fn import_resolved(cfg: &Config, input: &std::path::Path) -> Result<()> {
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    ctl.clear_phase("rels")?;

    // The manifest records each type's property shape, so the loader can take
    // the property-less fast path without re-inspecting the data.
    let manifest: serde_json::Value = {
        let p = input.join("manifest.json");
        match std::fs::read_to_string(&p) {
            Ok(s) => serde_json::from_str(&s).unwrap_or(json!({})),
            Err(_) => {
                tracing::warn!("no manifest.json in {}; assuming all types have properties", input.display());
                json!({})
            }
        }
    };

    // Element ids are reused after deletion, so sampling "do these ids exist"
    // cannot detect staleness. Compare the id map generation token instead.
    let current = MemoryResolver::generation(&cfg.path(&cfg.storage.id_map))?;
    match manifest.get("idmap_generation").and_then(|v| v.as_str()) {
        Some(g) if g == current => {}
        Some(g) => {
            return Err(anyhow!(
                "resolved data is stale: it was built against id map generation {g}, \
                 but the current id map is {current}. Re-run the Spark resolve job \
                 against the current id map."
            ));
        }
        None => tracing::warn!(
            "manifest has no idmap_generation; cannot verify the resolved data \
             matches the current id map"
        ),
    }

    let mut files: Vec<std::path::PathBuf> = Vec::new();
    collect_parquet(input, &mut files)?;
    files.sort();
    if files.is_empty() {
        return Err(anyhow!("no .parquet files under {}", input.display()));
    }

    let mut by_type: BTreeMap<String, (i64, i64)> = BTreeMap::new();

    for f in &files {
        let Some(rel_type) = parquet_io::rel_type_from_path(input, f) else {
            continue;
        };
        let (wave, partition) = parquet_io::wave_part_from_path(f);
        let rows = parquet_io::row_count(f)?;
        if rows == 0 {
            continue;
        }

        let shape = manifest
            .get("types")
            .and_then(|t| t.get(&rel_type))
            .and_then(|t| t.get("property_shape"))
            .and_then(|v| v.as_str())
            .unwrap_or("uniform");
        let entity = format!("{rel_type}\u{1}{}", if shape == "none" { "n" } else { "p" });

        // Chunk by row range. A Parquet file is immutable and its row order is
        // fixed, so (file, offset, count) is as deterministically re-readable as
        // the byte ranges used for JSONL — which is what the exactly-once
        // protocol needs (../PLAN.md §4).
        let batch = cfg.batching.rel_batch_rows as i64;
        let mut off = 0i64;
        while off < rows {
            let n = batch.min(rows - off);
            ctl.put_chunk(&Chunk {
                batch_id: batch_id(&cfg.run.name, "rels", &f.to_string_lossy(), off as u64, (off + n) as u64),
                phase: "rels".into(),
                entity: entity.clone(),
                file: f.to_string_lossy().to_string(),
                start_off: off as u64,
                end_off: (off + n) as u64,
                rows: n,
                state: State::Pending,
                attempts: 0,
                wave,
                partition,
            })?;
            off += n;
        }

        let e = by_type.entry(rel_type).or_insert((0, 0));
        e.0 += rows;
        e.1 += 1;
    }

    for (t, (rows, nfiles)) in &by_type {
        tracing::info!("{t}: {rows} rows across {nfiles} parquet file(s)");
    }
    tracing::info!(
        "imported {} rows from {}",
        by_type.values().map(|v| v.0).sum::<i64>(),
        input.display()
    );
    Ok(())
}

fn collect_parquet(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
    for e in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let p = e?.path();
        if p.is_dir() {
            collect_parquet(&p, out)?;
        } else if parquet_io::is_parquet(&p.to_string_lossy()) {
            out.push(p);
        }
    }
    Ok(())
}
