//! Derived chains: the `NEXT` spine and the moving `LATEST` pointer.
//!
//! Two of the three reference models are timelines — a patient's encounters, a
//! customer's days and events. Modelled directly, each carries three
//! relationship types that say nothing the node rows do not already imply:
//!
//! ```text
//! (Patient)-[:FIRST_ENCOUNTER]->(E1)-[:NEXT]->(E2)-[:NEXT]->(E3)<-[:LAST_ENCOUNTER]-(Patient)
//! ```
//!
//! Given each encounter's owner and its position in the sequence, all three are
//! *derivable*. Asking ETL to emit them is asking it to restate what it already
//! said, and on the incremental feed it is asking for something ETL cannot know:
//!
//! - `NEXT` from the chain's existing tail to the first arriving node requires
//!   the tail's identity. The tail is an unindexed temporal node that ETL has
//!   never seen and cannot look up. (§ `incremental::resolvable` — unindexed labels are
//!   not looked up, by design.)
//! - `LATEST` is not additive at all. It is a *moving* pointer: loading new
//!   members must delete the old edge and recreate it against the new tail. A
//!   feed of rows to create cannot express a deletion.
//!
//! So the loader derives them. ETL emits member nodes carrying an owner key and
//! an ordering field, and nothing else. The tail is found by traversing one hop
//! from the owner — which *is* indexed and already in the id map — so the thing
//! that cannot be looked up never has to be.
//!
//! The pointer move is safe here for a reason that predates this module: batches
//! are grouped by owner, so the transaction boundary is the owner boundary. A
//! chain's delete-and-recreate is atomic with its own append and cannot
//! interleave with another owner's. Replay is handled by the ledger, as with any
//! other batch.

use crate::config::{ChainCfg, Config, NodeSrc};
use crate::control::Control;
use crate::idmap::{IdResolver, MemoryResolver, Origin};
use crate::scan;
use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

/// Entity prefix marking a batch as chain anchors rather than plain edges.
pub const ANCHOR: &str = "\u{2}chain:";

/// A member's position in its chain. Numbers and strings both sort sensibly;
/// mixing them within one owner is a modelling error, so they are kept apart
/// and numbers sort first rather than panicking.
#[derive(PartialEq, PartialOrd)]
enum Ord2 {
    Num(f64),
    Str(String),
}

impl Ord2 {
    fn of(v: &Value) -> Option<Self> {
        match v {
            Value::Number(n) => n.as_f64().map(Ord2::Num),
            Value::String(s) => Some(Ord2::Str(s.clone())),
            _ => None,
        }
    }
    fn rank(&self) -> u8 {
        match self {
            Ord2::Num(_) => 0,
            Ord2::Str(_) => 1,
        }
    }
}

/// Look a field up on the row, then inside its property map.
fn field<'a>(row: &'a Value, props_field: &str, name: &str) -> Option<&'a Value> {
    row.get(name)
        .or_else(|| row.get(props_field).and_then(|p| p.get(name)))
}

/// Derive every declared chain into resolved edge files and anchor batches.
///
/// `wave` is the wave anchors run in — after every ordinary relationship type,
/// so the spine is complete before any pointer is placed.
pub fn derive(
    cfg: &Config,
    ctl: &Control,
    ids: &MemoryResolver,
    out_root: &Path,
    wave: i64,
) -> Result<i64> {
    let mut total = 0i64;
    for src in &cfg.nodes {
        let Some(ch) = &src.chain else { continue };
        total += derive_one(cfg, ctl, ids, out_root, wave, src, ch)?;
    }
    Ok(total)
}

fn derive_one(
    cfg: &Config,
    ctl: &Control,
    ids: &MemoryResolver,
    out_root: &Path,
    wave: i64,
    src: &NodeSrc,
    ch: &ChainCfg,
) -> Result<i64> {
    let owner_field = src.owner_field.as_deref().ok_or_else(|| {
        anyhow!(
            "{}: [nodes.chain] needs `owner_field` — a chain is ordered within \
             its owner, and without one there is nothing to order within",
            src.label
        )
    })?;
    if cfg.incremental.enabled && ch.latest.is_none() {
        return Err(anyhow!(
            "{}: [nodes.chain] needs `latest` for incremental loads. It is the \
             only way to find the chain's existing tail: the tail is an \
             unindexed node, so a one-hop traversal from the indexed owner is \
             the sole route to it. Without it an incremental load would start a \
             second, disconnected chain.",
            src.label
        ));
    }

    // owner key -> its members, each (sort position, member key)
    let mut by_owner: HashMap<String, Vec<(Ord2, String)>> = HashMap::new();
    let mut unordered = 0i64;

    for f in cfg.expand(&src.files)? {
        let file = f.to_string_lossy().to_string();
        let len = std::fs::metadata(&f)?.len();
        for row in scan::read_chunk(&file, 0, len)? {
            let (Some(key), Some(owner)) = (
                row.get(&src.key_field).and_then(|v| v.as_str()),
                row.get(owner_field).and_then(|v| v.as_str()),
            ) else {
                continue;
            };
            let Some(pos) = field(&row, &src.props_field, &ch.order_by).and_then(Ord2::of) else {
                unordered += 1;
                continue;
            };
            by_owner
                .entry(owner.to_string())
                .or_default()
                .push((pos, key.to_string()));
        }
    }

    if unordered > 0 {
        return Err(anyhow!(
            "{}: {unordered} rows have no usable `{}` value. A chain member \
             without a position cannot be placed, and guessing would silently \
             reorder a timeline.",
            src.label,
            ch.order_by
        ));
    }
    if by_owner.is_empty() {
        return Ok(0);
    }

    let np = cfg.concurrency.rel_workers.max(1);
    // Partitioned by owner, like every other owned type: two members of one
    // chain are never written concurrently, and two chains never contend.
    let mut spine: Vec<Vec<(String, String)>> = vec![Vec::new(); np];
    // Same rule the ordinary relationship path uses: an edge can only already
    // exist if both ends pre-date this run. On an indexed chain level a feed
    // may legitimately re-include members it already loaded, and CREATE would
    // duplicate the spine.
    let mut spine_merge: Vec<Vec<(String, String)>> = vec![Vec::new(); np];
    let mut anchors: Vec<Vec<Value>> = vec![Vec::new(); np];
    let (mut edges, mut unresolved) = (0i64, 0i64);

    for (owner, mut members) in by_owner {
        members.sort_by(|a, b| {
            a.0.rank()
                .cmp(&b.0.rank())
                .then_with(|| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal))
        });
        let idx = (crate::resolve::hash64(&owner) % np as u64) as usize;

        let Some(oid) = ids.get(&owner).map(|s| s.to_string()) else {
            unresolved += 1;
            continue;
        };
        let ids_of: Vec<String> = members
            .iter()
            .filter_map(|(_, k)| ids.get(k).map(|s| s.to_string()))
            .collect();
        if ids_of.len() != members.len() {
            unresolved += 1;
            continue;
        }

        for (i, w) in ids_of.windows(2).enumerate() {
            let both_old = members
                .get(i)
                .zip(members.get(i + 1))
                .map(|(a, b)| {
                    ids.origin(&a.1) == Some(Origin::PreExisting)
                        && ids.origin(&b.1) == Some(Origin::PreExisting)
                })
                .unwrap_or(false);
            let bucket = if both_old { &mut spine_merge } else { &mut spine };
            bucket[idx].push((w[0].clone(), w[1].clone()));
            edges += 1;
        }
        anchors[idx].push(json!({
            "o": oid,
            "h": ids_of.first().unwrap(),
            "t": ids_of.last().unwrap(),
        }));
    }

    if unresolved > 0 {
        // Harsher than a dangling relationship row, and deliberately so: the
        // member nodes are already committed, so skipping here leaves them in
        // the graph attached to nothing. Observed once — 40 Day nodes loaded
        // with no chain, because their Customers were never resolved.
        let msg = format!(
            "{}: {unresolved} chains have an unresolved owner. Their members are \
             already loaded and would be left unlinked. The owner label must be \
             indexed and resolvable so `sync-ids` can find it.",
            src.label
        );
        if cfg.safety.on_dangling_rel == "skip" {
            tracing::warn!("{msg} (on_dangling_rel=skip)");
        } else {
            return Err(anyhow!(msg));
        }
    }

    // The spine is ordinary CREATE traffic and goes through the normal path.
    let dir = out_root.join(&ch.next);
    std::fs::create_dir_all(&dir)?;
    for (mode, buckets) in [("c", &mut spine), ("m", &mut spine_merge)] {
        for (i, rows) in buckets.iter_mut().enumerate() {
            if rows.is_empty() {
                continue;
            }
            rows.sort();
            let path = dir.join(format!("part-{mode}-{i:05}.jsonl"));
            let mut w = BufWriter::new(
                File::create(&path).with_context(|| format!("creating {}", path.display()))?,
            );
            for (s, e) in rows.iter() {
                writeln!(w, "{}", json!({"s": s, "e": e, "props": {}}))?;
            }
            w.flush()?;
            crate::resolve::register_chunks(
                cfg, ctl, &ch.next, &path.to_string_lossy(), 0, i as i64, false, mode == "m",
            )?;
        }
    }

    // Anchors are their own entity: one row per owner, executed as a
    // find-tail / relink / move-pointer statement rather than a plain CREATE.
    let adir = out_root.join(format!("__chain_{}", src.label));
    std::fs::create_dir_all(&adir)?;
    let mut chains = 0i64;
    for (i, rows) in anchors.iter().enumerate() {
        if rows.is_empty() {
            continue;
        }
        let path = adir.join(format!("part-{i:05}.jsonl"));
        let mut w = BufWriter::new(File::create(&path)?);
        for r in rows {
            writeln!(w, "{r}")?;
        }
        w.flush()?;
        chains += rows.len() as i64;
        crate::resolve::register_anchor_chunks(
            cfg,
            ctl,
            &format!("{ANCHOR}{}", src.label),
            &path.to_string_lossy(),
            wave,
            i as i64,
        )?;
    }

    tracing::info!(
        "{}: derived {edges} {} edges and {chains} chain anchors ({}{})",
        src.label,
        ch.next,
        ch.first.as_deref().unwrap_or("-"),
        ch.latest
            .as_deref()
            .map(|l| format!(" / {l} moves"))
            .unwrap_or_default()
    );
    Ok(edges + chains)
}
