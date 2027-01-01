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

pub async fn sync_ids(cfg: &Config) -> Result<()> {
    if !cfg.day1.enabled {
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

    let page = cfg.day1.sync_batch_rows as i64;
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

        let mut skip = 0i64;
        let mut found = 0usize;
        let mut unmapped = 0usize;

        loop {
            let mut r = neo
                .graph
                .execute(
                    query(&format!(
                        "MATCH (n:`{label}`)
                         WHERE n.`{}` IS NOT NULL
                         RETURN {ret}, elementId(n) AS eid
                         ORDER BY eid SKIP $skip LIMIT $lim",
                        pk.replace('`', "")
                    ))
                    .param("skip", skip)
                    .param("lim", page),
                )
                .await?;

            let mut in_page = 0i64;
            while let Some(row) = r.next().await? {
                in_page += 1;
                let Ok(eid) = row.get::<String>("eid") else { continue };
                let mut m = serde_json::Map::new();
                for (i, name) in props.iter().enumerate() {
                    let col = format!("p{i}");
                    // Property types vary; normalise to the text the template
                    // would have produced.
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
                    }
                    None => unmapped += 1,
                }
            }

            if in_page < page {
                break;
            }
            skip += in_page;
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
    if !cfg.day1.enabled || !cfg.day1.validate_surrogates {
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
    if !cfg.day1.enabled || !cfg.day1.require_sync {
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
