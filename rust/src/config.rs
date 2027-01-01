//! `dlt.toml` parsing. See ../PLAN.md §2.

use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Deserialize)]
pub struct Config {
    pub run: RunCfg,
    pub neo4j: Neo4jCfg,
    #[serde(default)]
    pub concurrency: ConcurrencyCfg,
    #[serde(default)]
    pub batching: BatchingCfg,
    #[serde(default)]
    pub storage: StorageCfg,
    #[serde(default)]
    pub safety: SafetyCfg,
    /// Incremental ("Day 1") loading. `[day1]` is still accepted as the
    /// section name so existing configs keep working.
    #[serde(default, alias = "day1")]
    pub incremental: IncrementalCfg,
    #[serde(default)]
    pub nodes: Vec<NodeSrc>,
    #[serde(default)]
    pub relationships: Vec<RelSrc>,

    /// Absolute directory the config was loaded from; all relative paths resolve
    /// against this so the tool can be run from anywhere.
    #[serde(skip)]
    pub base: PathBuf,
}

#[derive(Debug, Deserialize)]
pub struct RunCfg {
    pub name: String,
    /// Path to model.json, relative to the config file.
    #[serde(default)]
    pub model: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Neo4jCfg {
    pub uri: String,
    #[serde(default = "d_db")]
    pub database: String,
    /// Env var holding `user:password`. Preferred over the inline fields.
    #[serde(default)]
    pub auth_env: Option<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default = "d_maxconn")]
    pub max_connections: usize,
}

impl Neo4jCfg {
    /// Resolve credentials, preferring `auth_env` over inline values.
    pub fn credentials(&self) -> Result<(String, String)> {
        if let Some(var) = &self.auth_env {
            if let Ok(v) = std::env::var(var) {
                let (u, p) = v.split_once(':').with_context(|| {
                    format!("env var {var} must be in the form user:password")
                })?;
                return Ok((u.to_string(), p.to_string()));
            }
        }
        match (&self.user, &self.password) {
            (Some(u), Some(p)) => Ok((u.clone(), p.clone())),
            _ => anyhow::bail!(
                "no Neo4j credentials: set env var {:?} to user:password, \
                 or put user/password in [neo4j]",
                self.auth_env.as_deref().unwrap_or("NEO4J_AUTH")
            ),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ConcurrencyCfg {
    #[serde(default = "d_node_workers")]
    pub node_workers: usize,
    #[serde(default = "d_rel_workers")]
    pub rel_workers: usize,
}

#[derive(Debug, Deserialize)]
pub struct BatchingCfg {
    #[serde(default = "d_node_batch")]
    pub node_batch_rows: usize,
    #[serde(default = "d_rel_batch")]
    pub rel_batch_rows: usize,
}

#[derive(Debug, Deserialize)]
pub struct StorageCfg {
    #[serde(default = "d_control")]
    pub control_db: String,
    #[serde(default = "d_idmap")]
    pub id_map: String,
    #[serde(default = "d_resolved")]
    pub resolved_dir: String,
}

#[derive(Debug, Deserialize)]
pub struct SafetyCfg {
    /// Write a `_DltBatch` ledger node inside each data transaction.
    /// Required for exactly-once; see ../PLAN.md §4.
    #[serde(default = "d_true")]
    pub ledger: bool,
    /// Carry the generated id array on **node-phase** markers.
    ///
    /// On by default, and the reasoning is worth keeping: because markers are
    /// swept as soon as the batch is durable locally, the array is never resident
    /// at scale — peak is in-flight batches only, on the order of megabytes. What
    /// it costs is transient write amplification, roughly 9% on top of a node
    /// batch, freed within seconds.
    ///
    /// What it buys is that *every* node batch is self-recovering after a lost
    /// response, for every label, with no dependency on a natural primary key
    /// existing or being indexed. That is a better trade than a repair path that
    /// only works for some labels.
    ///
    /// **Relationship markers never carry ids** — the rel phase has no mapping to
    /// rebuild, so for the larger dataset this costs nothing either way.
    #[serde(default = "d_true")]
    pub ledger_store_ids: bool,
    /// Delete committed markers in bulk every N batches, keeping the ledger's
    /// resident size proportional to in-flight work rather than to the whole run.
    #[serde(default = "d_sweep")]
    pub ledger_sweep_every: usize,
    /// Treat the Neo4j ledger as the durable record of what committed, instead
    /// of the local control database.
    ///
    /// **For ephemeral compute** — a Databricks driver, a Kubernetes pod with no
    /// persistent volume. Normally the local store is authoritative and the
    /// ledger only resolves indeterminate batches; losing the local store would
    /// make every batch look PENDING and replay the entire load.
    ///
    /// With this on:
    ///   * markers are never swept, so the ledger is a complete record
    ///   * node markers always carry their ids, so the id map is rebuildable
    ///   * **every** batch checks the ledger before writing, not just
    ///     indeterminate ones
    ///
    /// Costs one index seek per batch and a ledger that grows with the run
    /// (~8 GB per 10^9 nodes). Buys the ability to lose local disk entirely and
    /// still resume without duplicating.
    #[serde(default)]
    pub recover_from_ledger: bool,
    /// reject | skip | fail
    #[serde(default = "d_reject")]
    pub on_dangling_rel: String,
    /// Bounded retries for failures *of the batch* — a deadlock, a lock timeout.
    /// These are the loader's own fault and should not be retried forever.
    #[serde(default = "d_retries")]
    pub max_retries: usize,
    /// How long to keep waiting when the *server* is unreachable — a crash, a
    /// restart, a network partition.
    ///
    /// Deliberately separate from `max_retries`. A load is a controlled
    /// operation that may run for hours; a server restart in the middle of it is
    /// a transient infrastructure event, not a reason to abandon the run. These
    /// attempts do not count against `max_retries`, because nothing about the
    /// batch is wrong.
    #[serde(default = "d_window")]
    pub unavailable_window: String,
    /// How often to probe a server that is down.
    #[serde(default = "d_probe")]
    pub probe_interval: String,
}

/// Parse "30m" / "90s" / "500ms". Bare numbers are seconds.
pub fn parse_duration(s: &str) -> std::time::Duration {
    use std::time::Duration;
    let s = s.trim();
    let (num, mult) = if let Some(v) = s.strip_suffix("ms") {
        (v, 1u64)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1_000)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60_000)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600_000)
    } else {
        (s, 1_000)
    };
    Duration::from_millis(num.trim().parse::<u64>().unwrap_or(0) * mult)
}

/// Incremental (Day-1) loading: the graph already contains data from a previous
/// run, so nodes may already exist and relationships may already connect.
///
/// Off by default. A Day-0 load must not pay for any of this.
#[derive(Debug, Deserialize, Clone)]
pub struct IncrementalCfg {
    #[serde(default)]
    pub enabled: bool,
    /// Skip node rows whose key is already in the id map.
    ///
    /// Makes the node phase idempotent: re-running a feed that overlaps a
    /// previous one creates nothing twice. The check is against the map, not
    /// the database, so it costs nothing per row.
    #[serde(default = "d_true")]
    pub skip_existing_nodes: bool,
    /// For a `unique_pair` relationship whose endpoints both pre-date this run,
    /// use MERGE instead of CREATE.
    ///
    /// MERGE between two already-known nodes walks the smaller endpoint's
    /// relationship chain — no index required. Crucially this is decided per
    /// *batch* at resolve time, so a batch is never a mix of CREATE and MERGE.
    #[serde(default = "d_true")]
    pub merge_existing_pairs: bool,
    /// Refuse to run a Day-1 load unless `sync-ids` has rebuilt the map since
    /// the last reset.
    ///
    /// On by default, and it should stay on. Day-1 is not necessarily layered
    /// straight on top of Day-0 — other writers, deletions or a restore may have
    /// intervened — and because Neo4j reuses element ids after deletion, an
    /// inherited map can point at the wrong node rather than at nothing.
    #[serde(default = "d_true")]
    pub require_sync: bool,
    /// Sample the input against the id map before loading, to catch a
    /// `surrogate_template` that does not reproduce the feed's keys.
    #[serde(default = "d_true")]
    pub validate_surrogates: bool,
    /// Page size for `sync-ids` when reading node ids back from the database.
    #[serde(default = "d_sync_batch")]
    pub sync_batch_rows: usize,
}

impl Default for IncrementalCfg {
    fn default() -> Self {
        Self {
            enabled: false,
            skip_existing_nodes: true,
            merge_existing_pairs: true,
            require_sync: true,
            validate_surrogates: true,
            sync_batch_rows: 50_000,
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct NodeSrc {
    pub label: String,
    pub files: Vec<String>,
    #[serde(default = "d_key_field")]
    pub key_field: String,
    #[serde(default = "d_props_field")]
    pub props_field: String,
    #[serde(default)]
    pub additional_labels_field: Option<String>,
    /// Column naming the owning root entity; enables owner-grouped scheduling
    /// (../PLAN.md §7 Layer 3 step 0).
    #[serde(default)]
    pub owner_field: Option<String>,
    /// Write the load-time surrogate key onto the node as a property.
    ///
    /// **Off by default, deliberately.** `nodeKey` is not a business primary key:
    /// it is a value the ETL synthesises to drive this load. The real primary key
    /// is inside `properties` and is what the application indexes and queries.
    /// Materialising the surrogate would add a property to every node that nothing
    /// ever reads. The key->id map outside the database is where it belongs.
    ///
    /// Turn it on only if you specifically want the surrogate queryable — for
    /// debugging a load, say.
    #[serde(default)]
    pub store_key: bool,
    /// Property name to store the surrogate under, when `store_key` is on.
    /// Defaults to `key_field`.
    #[serde(default)]
    pub key_property: Option<String>,
    /// Input format for this source: `jsonl` (default) or `csv`.
    ///
    /// CSV is read directly, with no JSONL intermediate. At a billion rows that
    /// is the difference between 18 GB already on disk and ~286 GB of converted
    /// files, so for the large tier it is not a convenience, it is the only way
    /// the load fits.
    #[serde(default = "d_jsonl")]
    pub format: String,
    /// Create this node together with its two relationships, in one statement.
    ///
    /// For a *bridge* label — one that exists only to join two other nodes, like
    /// a per-(customer, product) Summary — the node's id is never needed outside
    /// the transaction that creates it. Declaring it here keeps it out of the
    /// key->id map entirely: at 1e9 summaries that is the difference between a
    /// ~100 GB map and a ~0.1 GB one.
    #[serde(default)]
    pub bridge: Option<BridgeCfg>,
    /// The real primary key: the property *inside* `properties` that the
    /// application indexes. Not used for Day-0 loading, which resolves entirely
    /// through the surrogate; needed for Day-1 incremental, where existing nodes
    /// must be found in the database (../PLAN.md §9).
    #[serde(default)]
    pub pk_field: Option<String>,
    /// How to rebuild this label's load surrogate from a node already in the
    /// database, e.g. `"C-{customerId}"`.
    ///
    /// Only `sync-ids` needs it, and only when the persisted id map is missing.
    /// The surrogate is deliberately never written to the graph, so without a
    /// template there is no way back from a stored node to the key that
    /// relationship rows use. Placeholders name properties.
    #[serde(default)]
    pub surrogate_template: Option<String>,
    /// How an existing node of this label is found on an incremental load.
    /// Unset means "by index if indexed, otherwise not at all".
    #[serde(default)]
    pub locate: Option<LocateCfg>,
    /// Declare this node source as a chain (timeline) and let the loader
    /// derive its `NEXT` spine and pointers. See `chain.rs`.
    #[serde(default)]
    pub chain: Option<ChainCfg>,
    /// Whether this label is indexed — which also decides whether an
    /// incremental load looks it up at all. Unset = use the model
    /// (temporal/owned labels are not indexed; see `Model::should_index`).
    ///
    /// An unindexed label is never looked up and all its rows are treated as
    /// new. That is the point: the label is unindexed because nothing needs to
    /// find one of its nodes individually, and indexing it just so the loader
    /// can deduplicate would cost more than the load itself.
    #[serde(default)]
    pub indexed: Option<bool>,
}

/// How to find an existing node of a label that is *not* indexed.
///
/// The default rule — look up only what is indexed — leaves a gap in the
/// middle of a chain of chains. `Day` in `Customer -> Day -> Event` is still a
/// temporal node: there is one per customer per period and the count grows
/// without bound, so indexing it is exactly the cost this loader exists to
/// avoid. But events arriving for a day that already exists have to find it.
///
/// The way out is the same one the chain itself uses. A `Day` is one hop from
/// an indexed `Customer` along the `LATEST_DAY` pointer, so it can be located
/// by traversal instead of by index — O(1) per owner, no index, no scan.
///
/// This is only sound when the feed targets the tail of the chain. That is a
/// property of how the data *arrives*, not of the model, which is why it has
/// to be declared rather than inferred: an append-only stream in time order is
/// safe at `window = 0`, a feed that can be a few periods late needs a larger
/// window, and a feed that can touch arbitrary history cannot be anchored at
/// all and the label has to be indexed.
#[derive(Debug, Deserialize, Clone)]
pub struct LocateCfg {
    /// `anchor` — traverse from the owner. (`index` is the default behaviour
    /// and needs no declaration.)
    pub strategy: String,
    /// The owner's pointer to traverse, normally the chain's `latest`.
    pub via: String,
    /// How far back along the chain to look from the pointer's target. 0 means
    /// the tail only, which fits a strictly in-order feed.
    #[serde(default)]
    pub window: usize,
    /// The chain relationship walked backwards to reach earlier members.
    /// Defaults to the member's own `[nodes.chain] next`.
    #[serde(default)]
    pub back_via: Option<String>,
}

/// A chain (timeline) of temporal nodes within one owner.
///
/// Declaring this replaces three relationship feeds with an ordering field.
/// ETL stops emitting `NEXT`, the head pointer and the tail pointer; the
/// loader derives all three from each member's owner and position.
#[derive(Debug, Deserialize, Clone)]
pub struct ChainCfg {
    /// Field giving each member its position within its owner's chain —
    /// a sequence number or a timestamp. Looked up on the row, then in its
    /// property map.
    pub order_by: String,
    /// The spine relationship, member to next member.
    pub next: String,
    /// Stable pointer from owner to the chain's first member. Created once,
    /// when the chain begins; never moved.
    #[serde(default)]
    pub first: Option<String>,
    /// Moving pointer from owner to the chain's current last member. Deleted
    /// and recreated on every load that extends the chain — and the only route
    /// back to the existing tail, which is unindexed and so cannot be looked
    /// up. Required once `[day1]` is enabled.
    #[serde(default)]
    pub latest: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct BridgeCfg {
    /// Column holding the start node's business key, and the prefix that turns
    /// it into the surrogate used in the id map.
    pub start_column: String,
    #[serde(default)]
    pub start_prefix: String,
    pub end_column: String,
    #[serde(default)]
    pub end_prefix: String,
    /// Relationship from the start node into this one, and from this one out to
    /// the end node.
    pub start_rel: String,
    pub end_rel: String,
    /// Columns to carry onto the node, with their Neo4j types:
    /// `{ numPurchases = "long", avgPrice = "double" }`
    #[serde(default)]
    pub props: std::collections::BTreeMap<String, String>,
}

impl NodeSrc {
    pub fn is_csv(&self) -> bool {
        self.format.eq_ignore_ascii_case("csv")
    }
    pub fn key_prop(&self) -> &str {
        self.key_property.as_deref().unwrap_or(&self.key_field)
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct RelSrc {
    #[serde(rename = "type")]
    pub rel_type: String,
    pub files: Vec<String>,
    #[serde(default = "d_start_field")]
    pub start_field: String,
    #[serde(default = "d_end_field")]
    pub end_field: String,
    #[serde(default = "d_props_field")]
    pub props_field: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config {}", path.display()))?;
        let mut cfg: Config =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        cfg.base = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .canonicalize()
            .unwrap_or_else(|_| PathBuf::from("."));
        Ok(cfg)
    }

    /// Resolve a config-relative path to an absolute one.
    pub fn path(&self, rel: &str) -> PathBuf {
        let p = Path::new(rel);
        if p.is_absolute() {
            p.to_path_buf()
        } else {
            self.base.join(p)
        }
    }

    /// Expand a list of globs into concrete files, sorted for determinism.
    pub fn expand(&self, patterns: &[String]) -> Result<Vec<PathBuf>> {
        let mut out = Vec::new();
        for pat in patterns {
            let full = self.path(pat);
            let s = full.to_string_lossy().to_string();
            for entry in glob::glob(&s).with_context(|| format!("bad glob {s}"))? {
                let p = entry?;
                if p.is_file() {
                    out.push(p);
                }
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }
}

// Defaults -------------------------------------------------------------------

fn d_db() -> String {
    "neo4j".into()
}
fn d_maxconn() -> usize {
    32
}
fn d_node_workers() -> usize {
    8
}
fn d_rel_workers() -> usize {
    4
}
fn d_node_batch() -> usize {
    5_000
}
fn d_rel_batch() -> usize {
    2_000
}
fn d_control() -> String {
    "state/control.sqlite".into()
}
fn d_idmap() -> String {
    "state/idmap.jsonl".into()
}
fn d_resolved() -> String {
    "state/resolved".into()
}
fn d_true() -> bool {
    true
}
fn d_reject() -> String {
    "reject".into()
}
fn d_retries() -> usize {
    5
}
fn d_sweep() -> usize {
    200
}
fn d_sync_batch() -> usize {
    50_000
}
fn d_window() -> String {
    "30m".into()
}
fn d_probe() -> String {
    "10s".into()
}
fn d_key_field() -> String {
    "nodeKey".into()
}
fn d_props_field() -> String {
    "properties".into()
}
fn d_jsonl() -> String {
    "jsonl".into()
}
fn d_start_field() -> String {
    "startNode".into()
}
fn d_end_field() -> String {
    "endNode".into()
}

impl Default for ConcurrencyCfg {
    fn default() -> Self {
        Self {
            node_workers: d_node_workers(),
            rel_workers: d_rel_workers(),
        }
    }
}
impl Default for BatchingCfg {
    fn default() -> Self {
        Self {
            node_batch_rows: d_node_batch(),
            rel_batch_rows: d_rel_batch(),
        }
    }
}
impl Default for StorageCfg {
    fn default() -> Self {
        Self {
            control_db: d_control(),
            id_map: d_idmap(),
            resolved_dir: d_resolved(),
        }
    }
}
impl Default for SafetyCfg {
    fn default() -> Self {
        Self {
            ledger: true,
            ledger_store_ids: true,
            ledger_sweep_every: d_sweep(),
            recover_from_ledger: false,
            on_dangling_rel: d_reject(),
            max_retries: d_retries(),
            unavailable_window: d_window(),
            probe_interval: d_probe(),
        }
    }
}
