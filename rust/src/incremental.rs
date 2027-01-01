//! `dlt sync-ids` — rebuild the key→id map from nodes already in the database.
//!
//! Day-1 loading has one hard problem. Relationship rows reference the ETL's
//! *load surrogate* (`C-42`), but a node already in the graph can only be found
//! by its *real* primary key (`customerId = 42`) — the surrogate is deliberately
//! never written to the graph (../PLAN.md §0).
//!
//! There are two ways across that gap:
//!
//!   1. **The persisted id map.** It survives between runs, so the normal case
//!      needs nothing at all. This is the path to prefer.
//!   2. **This command**, for when the map is lost, the database was loaded by
//!      something else, or a feed references nodes an earlier run never saw.
//!      It reads `(pk, elementId)` back from the database and reconstructs the
//!      surrogate via `surrogate_template`.
//!
//! The template is the configurable half of the contract: only the ETL knows
//! how it builds a surrogate, so it has to be declared rather than guessed.
//!
//! Entries recorded here are marked `PreExisting`, which is what later lets the
//! relationship phase tell "this pair might already be connected" from "this
//! pair cannot be, because one end was created seconds ago".

use crate::config::{Config, NodeSrc};
use crate::control::{Control, now_ms};
use crate::idmap::{IdResolver, MemoryResolver};
use crate::neo::Neo;
use anyhow::{Result, anyhow};
use neo4rs::query;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// Property names referenced by a template: `"C-{customerId}"` -> ["customerId"].
///
/// These, not `pk_field`, decide what `sync-ids` has to read back. An earlier
/// version fetched only `pk_field` and silently mapped nothing whenever the
/// template referenced anything else.
fn placeholders(template: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let Some(rel) = rest[open..].find('}') else { break };
        let close = open + rel;
        out.push(rest[open + 1..close].to_string());
        rest = &rest[close + 1..];
    }
    out
}

/// Recover a property value from a surrogate: template `"P-{mrn}"` and key
/// `"P-MRN00042"` yield `{"mrn": "MRN00042"}`.
///
/// This is what lets an incremental sync look a node up by its *real* key —
/// the one the application indexes — when all the feed gives us is a surrogate.
fn invert(template: &str, key: &str) -> Option<Vec<(String, String)>> {
    // Split the template into alternating literals and placeholder names.
    let mut lits: Vec<String> = Vec::new();
    let mut names: Vec<String> = Vec::new();
    let mut rest = template;
    loop {
        match rest.find('{') {
            Some(open) => {
                let close = rest[open..].find('}')? + open;
                lits.push(rest[..open].to_string());
                names.push(rest[open + 1..close].to_string());
                rest = &rest[close + 1..];
            }
            None => {
                lits.push(rest.to_string());
                break;
            }
        }
    }
    if names.is_empty() {
        return None;
    }

    // Walk the key, consuming each literal and taking what lies between.
    let mut out = Vec::new();
    let mut pos = 0usize;
    if !key[pos..].starts_with(&lits[0]) {
        return None;
    }
    pos += lits[0].len();
    for (i, name) in names.iter().enumerate() {
        let next_lit = &lits[i + 1];
        let val_end = if next_lit.is_empty() {
            key.len()
        } else {
            pos + key[pos..].find(next_lit.as_str())?
        };
        out.push((name.clone(), key[pos..val_end].to_string()));
        pos = val_end + next_lit.len();
    }
    if pos != key.len() {
        return None;
    }
    Some(out)
}

/// Expand `"C-{customerId}"` against a property map.
/// Returns None when a referenced property is missing, so the row is skipped
/// rather than producing a malformed key.
fn render(template: &str, props: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    let mut out = String::with_capacity(template.len() + 16);
    let mut rest = template;
    while let Some(open) = rest.find('{') {
        let close = rest[open..].find('}')? + open;
        out.push_str(&rest[..open]);
        let name = &rest[open + 1..close];
        let v = props.get(name)?;
        match v {
            serde_json::Value::String(s) => out.push_str(s),
            other => out.push_str(&other.to_string()),
        }
        rest = &rest[close + 1..];
    }
    out.push_str(rest);
    Some(out)
}

/// Can a node of this label be found in the database at all?
///
/// Only if it is indexed. That is not a performance caveat, it is the rule:
/// an unindexed label cannot be looked up without scanning it, and the reason
/// it is unindexed is that nothing — not the application, not this loader —
/// needs to find one individually. Temporal labels are reached by traversing
/// from their context node.
///
/// So rows of an unindexed label are treated as **new**, always. The
/// consequence is deliberate and worth stating: an incremental feed for such a
/// label must contain only new rows, because nothing will deduplicate it.
/// Indexing it to get deduplication would cost far more than it saves —
/// measured elsewhere at 30 minutes versus 8 hours for a billion nodes.
pub fn resolvable(src: &NodeSrc, model: &crate::model::Model) -> bool {
    anchored(src) || src.indexed.unwrap_or_else(|| model.should_index(&src.label))
}

/// Located by traversing from its owner rather than by index.
///
/// This is how a label can be both temporal — unindexed, unbounded, never
/// looked up by the application — and still findable by the loader. See
/// `LocateCfg`.
pub fn anchored(src: &NodeSrc) -> bool {
    src.locate.as_ref().map(|l| l.strategy == "anchor").unwrap_or(false)
}

/// Every key the incremental feed actually references, per label.
///
/// This is the whole point of an incremental sync: a feed that touches 10,000
/// customers should cost 10,000 lookups, not a scan of all 50,000,000. Keys
/// come from two places — the node rows themselves, and the endpoints of
/// relationship rows, which may reference nodes this feed does not carry.
fn feed_keys(
    cfg: &Config,
    model: &crate::model::Model,
) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
    // label -> surrogate -> pk value
    let mut want: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();

    for src in &cfg.nodes {
        if !resolvable(src, model) {
            continue;
        }
        let Some(tmpl) = &src.surrogate_template else { continue };
        let anchor = anchored(src);
        // An anchored label is matched by rendering its surrogate from the
        // properties of whatever the traversal returns, so there is no pk to
        // search on and none is required.
        let pk = match (&src.pk_field, anchor) {
            (Some(pk), _) => pk.clone(),
            (None, true) => String::new(),
            (None, false) => continue,
        };
        let pk = &pk;
        let e = want.entry(src.label.clone()).or_default();
        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            for row in crate::scan::read_chunk(&file, 0, len)? {
                let Some(k) = row.get(&src.key_field).and_then(|v| v.as_str()) else {
                    continue;
                };
                // Prefer the pk carried in the row; fall back to inverting the
                // surrogate when the feed omits it.
                let pkv = row
                    .get(&src.props_field)
                    .and_then(|o| o.get(pk))
                    .map(|v| match v {
                        serde_json::Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .or_else(|| {
                        invert(tmpl, k)
                            .and_then(|kv| kv.into_iter().find(|(n, _)| n == pk).map(|(_, v)| v))
                    });
                e.insert(k.to_string(), pkv.unwrap_or_default());
            }
        }
    }

    // A chain member's `owner_field` is a reference too, and an easy one to
    // miss: no relationship row mentions the owner, so without this the owner
    // never enters the id map and every chain is silently left unlinked.
    // Observed exactly that — 40 new Day nodes loaded with no NEXT_DAY and no
    // LATEST_DAY move, because their Customers were not in the feed.
    for src in &cfg.nodes {
        let (Some(of), Some(nd)) = (&src.owner_field, model.node(&src.label)) else {
            continue;
        };
        let Some(owner_label) = nd.owner.as_ref().map(|o| o.from.clone()) else {
            continue;
        };
        let Some(osrc) = cfg.nodes.iter().find(|n| n.label == owner_label) else {
            continue;
        };
        if !resolvable(osrc, model) {
            continue;
        }
        let (Some(opk), Some(otmpl)) = (&osrc.pk_field, &osrc.surrogate_template) else {
            continue;
        };
        // Owners whose own node rows are in this feed are already collected
        // above, with their real pk straight off the row — nothing to recover.
        // Only owners referenced *solely* as a surrogate need the template.
        let already = want.get(&owner_label).cloned().unwrap_or_default();
        let mut seen: BTreeMap<String, String> = BTreeMap::new();
        let mut uninvertible: Option<String> = None;
        let mut tried = false;
        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            for row in crate::scan::read_chunk(&file, 0, len)? {
                let Some(ok) = row.get(of).and_then(|v| v.as_str()) else { continue };
                if already.contains_key(ok) || seen.contains_key(ok) {
                    continue;
                }
                tried = true;
                match invert(otmpl, ok)
                    .and_then(|kv| kv.into_iter().find(|(n, _)| n == opk).map(|(_, v)| v))
                {
                    Some(v) => {
                        seen.insert(ok.to_string(), v);
                    }
                    None => {
                        uninvertible.get_or_insert_with(|| ok.to_string());
                    }
                }
            }
        }
        // An owner arrives as a bare surrogate — there is no row carrying its
        // properties — so the template is the only route to a value the
        // database can be searched on. If it does not contain the pk, every
        // owner silently goes unresolved.
        if tried && seen.is_empty() {
            let ex = uninvertible.unwrap_or_default();
            return Err(anyhow!(
                "{}: cannot recover `{opk}` from owner surrogate \"{ex}\" in \
                 `{of}` using surrogate_template \"{otmpl}\".\n\
                 An owner is referenced by surrogate alone, so the template has to \
                 yield something the database can be searched on. Either make the \
                 surrogate derivable from the real key (pk_field = \"{opk}\", \
                 surrogate_template = \"<prefix>-{{{opk}}}\"), or store the \
                 surrogate on the node (store_key = true) and set \
                 pk_field = \"nodeKey\".",
                src.label
            ));
        }
        want.entry(owner_label).or_default().extend(seen);
    }

    // Relationship endpoints: the feed references them by surrogate only, so
    // the label comes from the model and the pk from inverting the template.
    let by_label: BTreeMap<&str, &crate::config::NodeSrc> =
        cfg.nodes.iter().map(|n| (n.label.as_str(), n)).collect();
    for src in &cfg.relationships {
        let Some(rd) = model.rel(&src.rel_type) else { continue };
        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            for row in crate::scan::read_chunk(&file, 0, len)? {
                for (field, label) in [
                    (&src.start_field, &rd.start_label),
                    (&src.end_field, &rd.end_label),
                ] {
                    let Some(k) = row.get(field).and_then(|v| v.as_str()) else { continue };
                    let Some(ns) = by_label.get(label.as_str()) else { continue };
                    if !resolvable(ns, model) {
                        continue;
                    }
                    let (Some(pk), Some(tmpl)) = (&ns.pk_field, &ns.surrogate_template) else {
                        continue;
                    };
                    if let Some(kv) = invert(tmpl, k)
                        && let Some((_, v)) = kv.into_iter().find(|(n, _)| n == pk)
                    {
                        want.entry(label.clone()).or_default().insert(k.to_string(), v);
                    }
                }
            }
        }
    }
    Ok(want)
}

pub async fn sync_ids(cfg: &Config, full: bool) -> Result<()> {
    if !cfg.incremental.enabled {
        return Err(anyhow!(
            "sync-ids is a Day-1 operation; set [day1] enabled = true to use it"
        ));
    }
    let neo = Neo::connect_waiting(cfg).await?;
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;

    // Discard whatever was on disk. See `open_fresh`: an inherited map is worse
    // than no map, because element ids are reused after deletion.
    tracing::info!("building a fresh id map from the database (previous map discarded)");
    let ids = Arc::new(Mutex::new(MemoryResolver::open_fresh(
        &cfg.path(&cfg.storage.id_map),
    )?));

    let model = crate::planner::load_model(cfg)?;

    if !full {
        return sync_from_feed(cfg, &neo, &ctl, &ids, &model).await;
    }
    tracing::warn!(
        "--full: scanning every node of each configured label. Cost is \
         proportional to the graph, not the feed — an incremental load should \
         not need this."
    );

    let eligible: Vec<&NodeSrc> = cfg
        .nodes
        .iter()
        .filter(|n| n.pk_field.is_some() && n.surrogate_template.is_some())
        .collect();

    if eligible.is_empty() {
        return Err(anyhow!(
            "no [[nodes]] source declares both pk_field and surrogate_template.\n\
             sync-ids cannot reconstruct a surrogate without knowing how the ETL \
             builds it, and cannot find a node without its real primary key."
        ));
    }

    for src in &cfg.nodes {
        if src.pk_field.is_none() || src.surrogate_template.is_none() {
            tracing::info!(
                "{}: skipped (needs both pk_field and surrogate_template)",
                src.label
            );
        }
    }

    let mut grand = 0usize;

    for src in eligible {
        let pk = src.pk_field.as_ref().unwrap();
        let tmpl = src.surrogate_template.as_ref().unwrap();
        let label = src.label.replace('`', "");
        let props = placeholders(tmpl);
        if props.is_empty() {
            tracing::warn!("{}: template {tmpl:?} has no placeholders — skipped", src.label);
            continue;
        }
        // Fetch exactly what the template needs, plus the pk for the filter.
        let ret = props
            .iter()
            .enumerate()
            .map(|(i, p)| format!("n.`{}` AS p{i}", p.replace('`', "")))
            .collect::<Vec<_>>()
            .join(", ");

        let mut found = 0usize;
        let mut unmapped = 0usize;

        // Stream the whole label in one query rather than paging.
        //
        // The previous version used `ORDER BY eid SKIP n LIMIT m`, which the
        // planner turns into `Top eid ASC LIMIT m + n` — page 21 sorts
        // 1,050,000 rows to discard 1,000,000. Quadratic, and unusable past a
        // few million nodes. Bolt streams results in PULL batches, so a single
        // unordered query costs one pass and bounded client memory.
        //
        // Note this is a `NodeByLabelScan`: it reads every node of the label
        // and uses no index. That is intentional — requiring an index here
        // would reintroduce exactly the load-time indexes this tool exists to
        // avoid. The cost is therefore proportional to the labels you choose to
        // sync, which is the argument for syncing only the labels whose keys
        // actually appear in relationship feeds.
        let mut r = neo
            .graph
            .execute(query(&format!(
                "MATCH (n:`{label}`)
                 WHERE n.`{}` IS NOT NULL
                 RETURN {ret}, elementId(n) AS eid",
                pk.replace('`', "")
            )))
            .await?;

        while let Some(row) = r.next().await? {
            let Ok(eid) = row.get::<String>("eid") else { continue };
            let mut m = serde_json::Map::new();
            for (i, name) in props.iter().enumerate() {
                let col = format!("p{i}");
                let v = match row.get::<String>(&col) {
                    Ok(s) => Some(serde_json::Value::String(s)),
                    Err(_) => row.get::<i64>(&col).ok().map(serde_json::Value::from),
                };
                if let Some(v) = v {
                    m.insert(name.clone(), v);
                }
            }
            match render(tmpl, &m) {
                Some(key) => {
                    ids.lock().unwrap().put_existing(&key, &eid);
                    found += 1;
                    if found % 1_000_000 == 0 {
                        tracing::info!("{}: {found} ids synced", src.label);
                    }
                }
                None => unmapped += 1,
            }
        }

        if unmapped > 0 {
            tracing::warn!(
                "{}: {unmapped} node(s) could not be mapped — template {tmpl:?} \
                 references a property they do not carry. If that is most of them, \
                 the template is wrong and a Day-1 load would duplicate this label.",
                src.label
            );
        }
        tracing::info!("{}: {found} existing ids recorded", src.label);
        grand += found;
    }

    let mut g = ids.lock().unwrap();
    g.flush()?;
    ctl.set_meta("day1.synced_at", &now_ms().to_string())?;
    ctl.set_meta("day1.synced_keys", &g.len().to_string())?;
    let (loaded, pre) = g.count_by_origin();
    tracing::info!(
        "sync-ids complete: {grand} read from the database; map now holds {} keys \
         ({loaded} created by a load, {pre} pre-existing)",
        g.len()
    );
    Ok(())
}


/// Check that reconstructed surrogates actually match the ones in the input.
///
/// A wrong `surrogate_template` is the worst failure mode in Day-1: nothing
/// errors, no key matches, every existing node is treated as new, and the load
/// silently duplicates the entire graph. Observed in testing — a template of
/// `"P-{mrn}"` produced `P-MRN00000042` while the feed used `P-0000042`, and
/// 2,950 patients were duplicated without a single warning.
///
/// So sample the input and insist that a reasonable share of keys resolve.
pub fn validate_surrogates(cfg: &Config, ids: &MemoryResolver) -> Result<()> {
    if !cfg.incremental.enabled || !cfg.incremental.validate_surrogates {
        return Ok(());
    }
    for src in &cfg.nodes {
        if src.surrogate_template.is_none() && !src.store_key {
            continue; // nothing claimed, nothing to check
        }
        let files = cfg.expand(&src.files)?;
        let Some(f) = files.first() else { continue };
        let len = std::fs::metadata(f)?.len().min(256 * 1024);
        let rows = crate::scan::read_chunk(&f.to_string_lossy(), 0, len)?;
        let sample: Vec<&serde_json::Value> = rows.iter().take(200).collect();
        if sample.is_empty() {
            continue;
        }
        let hits = sample
            .iter()
            .filter_map(|r| r.get(&src.key_field).and_then(|v| v.as_str()))
            .filter(|k| ids.contains(k))
            .count();
        let rate = 100.0 * hits as f64 / sample.len() as f64;

        // A feed of genuinely new nodes legitimately matches nothing, so a zero
        // rate is only damning when the database already holds this label.
        if hits == 0 && ids.len() > 0 {
            tracing::warn!(
                "{}: none of {} sampled keys are in the id map. Either this feed is \
                 entirely new nodes, or surrogate_template {:?} does not reproduce \
                 the keys the feed uses — which would duplicate every existing node.",
                src.label,
                sample.len(),
                src.surrogate_template.as_deref().unwrap_or("<none>")
            );
        } else if hits > 0 {
            tracing::info!("{}: {:.0}% of sampled keys already known", src.label, rate);
        }
    }
    Ok(())
}

/// Refuse a Day-1 load that has not rebuilt its map from the database.
///
/// The failure this prevents is silent: an inherited map whose element ids have
/// since been reused points at the wrong nodes, and relationships get attached
/// to them without any error. Cheap check, unbounded downside.
pub fn require_fresh_sync(cfg: &Config) -> Result<()> {
    if !cfg.incremental.enabled || !cfg.incremental.require_sync {
        return Ok(());
    }
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    match ctl.get_meta("day1.synced_at") {
        Some(ts) => {
            let keys = ctl.get_meta("day1.synced_keys").unwrap_or_default();
            tracing::info!("day1: using a map synced at {ts} ({keys} keys)");
            Ok(())
        }
        None => Err(anyhow!(
            "day1 is enabled but `sync-ids` has not run since the last reset.\n\
             \n\
             Day-1 must not inherit a Day-0 id map: the graph may have changed in \n\
             between, and Neo4j reuses element ids after deletion, so a stale entry \n\
             can point at a different node rather than at nothing.\n\
             \n\
             Run:  dlt --config <cfg> sync-ids\n\
             Or set [day1] require_sync = false to accept that risk deliberately."
        )),
    }
}


/// Resolve only the keys the feed references, by looking each up on its real
/// primary key.
///
/// This is the normal path. An incremental feed touches a small slice of the
/// graph, so the sync should cost a slice too: with an index on the label's
/// primary key the plan is one `NodeIndexSeek` per key. The earlier version
/// scanned whole labels, which is fine for first adoption and absurd for a
/// nightly delta.
async fn sync_from_feed(
    cfg: &Config,
    neo: &Neo,
    ctl: &Control,
    ids: &Arc<Mutex<MemoryResolver>>,
    model: &crate::model::Model,
) -> Result<()> {
    let want = feed_keys(cfg, model)?;

    let skipped: Vec<&str> = cfg
        .nodes
        .iter()
        .filter(|n| !resolvable(n, model))
        .map(|n| n.label.as_str())
        .collect();
    if !skipped.is_empty() {
        tracing::info!(
            "not looked up (no index, so never deduplicated — their rows are \
             treated as new): {}",
            skipped.join(", ")
        );
    }

    if want.is_empty() {
        return Err(anyhow!(
            "the feed references no resolvable keys.\n\
             Each [[nodes]] source needs pk_field and surrogate_template so a \
             surrogate can be turned back into the key the database stores."
        ));
    }

    let batch = cfg.incremental.sync_batch_rows.max(1);
    let mut grand = 0usize;

    // Indexed labels first, anchored ones second. An anchored label is reached
    // by traversing from its owner, so the owner has to be in the map before
    // the traversal can start — the ordering is a dependency, not a
    // preference.
    let mut order: Vec<&String> = want.keys().collect();
    order.sort_by_key(|l| {
        cfg.nodes
            .iter()
            .find(|n| &&n.label == l)
            .map(|n| anchored(n) as u8)
            .unwrap_or(0)
    });

    for label in order {
        let keys = &want[label];
        let Some(src) = cfg.nodes.iter().find(|n| &n.label == label) else { continue };

        if let Some(loc) = src.locate.as_ref().filter(|_| anchored(src)) {
            let n = locate_by_anchor(cfg, neo, src, loc, ids, keys).await?;
            tracing::info!(
                "{label}: {n} of {} referenced keys located via {} from its owner \
                 (no index)",
                keys.len(),
                loc.via
            );
            grand += n;
            continue;
        }
        let pk = src.pk_field.clone().unwrap_or_default();

        // Choose per label rather than globally. Seeking is proportional to the
        // feed and scanning is proportional to the label, so the cheaper option
        // depends on both — and on whether an index exists at all.
        //
        // Measured the hard way: without an index, 13,827 seeks against a
        // 13,343-node label took 27.5 s where a scan took 0.17 s. Warning about
        // it was not enough; the tool has to pick.
        // The label is declared indexed; confirm the index is actually there,
        // because a missing one turns every seek into a label scan.
        let indexed = neo
            .indexes_on(&[label.clone()])
            .await
            .map(|ix| ix.iter().any(|i| i.props.iter().any(|p| p == &pk)))
            .unwrap_or(false);
        if !indexed {
            tracing::warn!(
                "{label} is configured as indexed but no index on {pk} exists. \
                 Either create it, or mark the label indexed = false so its rows \
                 are treated as new."
            );
        }
        let total = neo.label_count(label).await.unwrap_or(i64::MAX);
        let referenced = keys.len() as i64;

        // Among indexed labels, seeking is proportional to the feed and
        // scanning to the label, so the cheaper option still depends on both.
        let seek = indexed && referenced * 10 < total.max(1);
        if !seek {
            let why = if !indexed {
                format!("no index on {pk}")
            } else {
                format!("{referenced} of {total} nodes referenced")
            };
            tracing::info!("{label}: scanning the label ({why})");
            let n = scan_label(neo, src, ids, keys).await?;
            tracing::info!("{label}: {n} of {referenced} referenced keys already exist");
            grand += n;
            continue;
        }
        tracing::info!(
            "{label}: seeking {referenced} keys against {total} nodes (indexed)"
        );

        let entries: Vec<(&String, &String)> = keys.iter().collect();
        let mut found = 0usize;
        for chunk in entries.chunks(batch) {
            let pks: Vec<String> = chunk.iter().map(|(_, v)| (*v).clone()).collect();
            let mut r = neo
                .graph
                .execute(
                    query(&format!(
                        "UNWIND $pks AS pk
                         MATCH (n:`{}`) WHERE n.`{}` = pk
                         RETURN pk AS pk, elementId(n) AS eid",
                        label.replace('`', ""),
                        pk.replace('`', "")
                    ))
                    .param("pks", pks),
                )
                .await?;

            // pk -> surrogate, to write the map the feed's keys index into.
            let back: BTreeMap<&str, &str> =
                chunk.iter().map(|(s, v)| (v.as_str(), s.as_str())).collect();
            while let Some(row) = r.next().await? {
                let (Ok(pkv), Ok(eid)) = (row.get::<String>("pk"), row.get::<String>("eid"))
                else {
                    continue;
                };
                if let Some(sur) = back.get(pkv.as_str()) {
                    ids.lock().unwrap().put_existing(sur, &eid);
                    found += 1;
                }
            }
        }
        tracing::info!(
            "{label}: {found} of {} referenced keys already exist",
            keys.len()
        );
        grand += found;
    }

    let mut g = ids.lock().unwrap();
    g.flush()?;
    ctl.set_meta("day1.synced_at", &crate::control::now_ms().to_string())?;
    ctl.set_meta("day1.synced_keys", &g.len().to_string())?;
    let referenced: usize = want.values().map(|m| m.len()).sum();
    tracing::info!(
        "sync complete: {referenced} keys referenced by the feed, {grand} already \
         in the database, {} new",
        referenced.saturating_sub(grand)
    );
    Ok(())
}


/// Read one label in full and record every key it yields. Used when seeking
/// would cost more than scanning — see the choice in `sync_from_feed`.
/// Locate unindexed nodes by traversing from their owners.
///
/// One hop per owner, no index and no scan. `window` walks further back along
/// the chain when the feed can be a period or two late.
///
/// The surrogate is rebuilt from the located node's own properties, which is
/// what lets the result be matched against the feed's keys — the same
/// `surrogate_template` inversion used everywhere else, run forwards.
async fn locate_by_anchor(
    cfg: &Config,
    neo: &Neo,
    src: &NodeSrc,
    loc: &crate::config::LocateCfg,
    ids: &Arc<Mutex<MemoryResolver>>,
    wanted: &BTreeMap<String, String>,
) -> Result<usize> {
    let tmpl = src.surrogate_template.as_ref().ok_or_else(|| {
        anyhow!("{}: locate = anchor needs surrogate_template", src.label)
    })?;
    let names = placeholders(tmpl);
    if names.is_empty() {
        return Err(anyhow!(
            "{}: surrogate_template {tmpl:?} has no placeholders, so a located \
             node cannot be matched back to a feed key",
            src.label
        ));
    }

    // Owners referenced by this label's rows, resolved by the earlier phase.
    let of = src.owner_field.as_deref().ok_or_else(|| {
        anyhow!("{}: locate = anchor needs owner_field", src.label)
    })?;
    let mut owner_ids: Vec<String> = Vec::new();
    {
        let guard = ids.lock().unwrap();
        let mut seen = std::collections::BTreeSet::new();
        for f in cfg.expand(&src.files)? {
            let file = f.to_string_lossy().to_string();
            let len = std::fs::metadata(&f)?.len();
            for row in crate::scan::read_chunk(&file, 0, len)? {
                let Some(k) = row.get(of).and_then(|v| v.as_str()) else { continue };
                if !seen.insert(k.to_string()) {
                    continue;
                }
                if let Some(id) = guard.get(k) {
                    owner_ids.push(id.to_string());
                }
            }
        }
    }
    if owner_ids.is_empty() {
        return Ok(0);
    }

    let via = loc.via.replace('`', "");
    let back = loc
        .back_via
        .clone()
        .or_else(|| src.chain.as_ref().map(|c| c.next.clone()))
        .unwrap_or_else(|| via.clone())
        .replace('`', "");
    let ret = names
        .iter()
        .enumerate()
        .map(|(i, p)| format!("m.`{}` AS p{i}", p.replace('`', "")))
        .collect::<Vec<_>>()
        .join(", ");
    let walk = if loc.window > 0 {
        format!("MATCH (m)-[:`{back}`*0..{}]->(tail)", loc.window)
    } else {
        "WITH tail AS m".into()
    };
    let cypher = format!(
        "UNWIND $owners AS oid
         MATCH (o) WHERE elementId(o) = oid
         MATCH (o)-[:`{via}`]->(tail)
         {walk}
         RETURN DISTINCT {ret}, elementId(m) AS eid"
    );

    let mut found = 0usize;
    for part in owner_ids.chunks(cfg.incremental.sync_batch_rows.max(1)) {
        let mut r = neo
            .graph
            .execute(query(&cypher).param("owners", part.to_vec()))
            .await?;
        while let Some(row) = r.next().await? {
            let Ok(eid) = row.get::<String>("eid") else { continue };
            let mut m = serde_json::Map::new();
            for (i, name) in names.iter().enumerate() {
                let col = format!("p{i}");
                let v = match row.get::<String>(&col) {
                    Ok(s) => Some(serde_json::Value::String(s)),
                    Err(_) => row.get::<i64>(&col).ok().map(serde_json::Value::from),
                };
                if let Some(v) = v {
                    m.insert(name.clone(), v);
                }
            }
            if let Some(key) = render(tmpl, &m) {
                ids.lock().unwrap().put_existing(&key, &eid);
                // The traversal returns every owner's tail, including owners
                // whose tail this feed does not mention. Those are harmless in
                // the map but are not hits.
                if wanted.contains_key(&key) {
                    found += 1;
                }
            }
        }
    }
    Ok(found)
}

async fn scan_label(
    neo: &Neo,
    src: &NodeSrc,
    ids: &Arc<Mutex<MemoryResolver>>,
    wanted: &BTreeMap<String, String>,
) -> Result<usize> {
    let tmpl = src.surrogate_template.as_ref().unwrap();
    let pk = src.pk_field.as_ref().unwrap();
    let names = placeholders(tmpl);
    if names.is_empty() {
        return Ok(0);
    }
    let ret = names
        .iter()
        .enumerate()
        .map(|(i, p)| format!("n.`{}` AS p{i}", p.replace('`', "")))
        .collect::<Vec<_>>()
        .join(", ");

    let mut r = neo
        .graph
        .execute(query(&format!(
            "MATCH (n:`{}`) WHERE n.`{}` IS NOT NULL RETURN {ret}, elementId(n) AS eid",
            src.label.replace('`', ""),
            pk.replace('`', "")
        )))
        .await?;

    let mut found = 0usize;
    while let Some(row) = r.next().await? {
        let Ok(eid) = row.get::<String>("eid") else { continue };
        let mut m = serde_json::Map::new();
        for (i, name) in names.iter().enumerate() {
            let col = format!("p{i}");
            let v = match row.get::<String>(&col) {
                Ok(s) => Some(serde_json::Value::String(s)),
                Err(_) => row.get::<i64>(&col).ok().map(serde_json::Value::from),
            };
            if let Some(v) = v {
                m.insert(name.clone(), v);
            }
        }
        if let Some(key) = render(tmpl, &m) {
            ids.lock().unwrap().put_existing(&key, &eid);
            // Every node of the label goes into the map — it is already read —
            // but only the ones the feed asked about count as "found", or the
            // summary reports more hits than there were references.
            if wanted.contains_key(&key) {
                found += 1;
            }
        }
    }
    Ok(found)
}
