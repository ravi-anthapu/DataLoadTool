//! `model.json` — labels, relationships, ownership, property schemas.
//! See ../PLAN.md §2.

use anyhow::{Context, Result};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    #[serde(default)]
    pub nodes: Vec<NodeDef>,
    #[serde(default)]
    pub relationships: Vec<RelDef>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeDef {
    pub label: String,
    /// Which relationship attaches this label to its owning root entity.
    #[serde(default)]
    pub owner: Option<OwnerDef>,
    /// A shared lookup label whose nodes are expected supernodes.
    #[serde(default)]
    pub dimension: bool,
    /// Should this label carry an index after the load?
    ///
    /// Left unset, it is derived: a label with an `owner` is a *temporal* node
    /// (encounter, transaction, event) reached only by traversing from its
    /// context node, never looked up individually — so it is not indexed. A root
    /// entity or dimension is looked up directly, so it is.
    ///
    /// This matters more than it looks. Measured on real data: 1B nodes with 4
    /// properties loaded in 30 min on 24 threads; the same load with 2 indexes
    /// present took 8 hours. Temporal nodes typically outnumber context nodes
    /// ~100:1, so indexing only the context labels keeps ~99% of the volume on
    /// the fast path.
    #[serde(default)]
    pub indexed: Option<bool>,
    /// Permitted property keys and their Neo4j types. NOT a required set.
    #[serde(default)]
    pub properties: HashMap<String, PropDef>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OwnerDef {
    #[serde(rename = "type")]
    pub rel_type: String,
    pub from: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PropDef {
    #[serde(rename = "type")]
    pub ty: String,
    /// Absence is the normal case; opt in to making it an error.
    #[serde(default)]
    pub required: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelDef {
    #[serde(rename = "type")]
    pub rel_type: String,
    pub start_label: String,
    pub end_label: String,
    /// chain | hub_dimension | unique_pair_bridge | generic
    #[serde(default)]
    pub shape: Option<String>,
    /// unique_pair | multi
    #[serde(default)]
    pub cardinality: Option<String>,
    /// start | end — which side is the supernode-prone one
    #[serde(default)]
    pub hot_side: Option<String>,
    #[serde(default)]
    pub properties: HashMap<String, PropDef>,
}

impl Model {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading model {}", path.display()))?;
        serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))
    }

    pub fn node(&self, label: &str) -> Option<&NodeDef> {
        self.nodes.iter().find(|n| n.label == label)
    }

    pub fn rel(&self, ty: &str) -> Option<&RelDef> {
        self.relationships.iter().find(|r| r.rel_type == ty)
    }

    /// True when both endpoints of `ty` are owned by the same root entity, so the
    /// type can be grouped by owner and loaded with zero contention
    /// (../PLAN.md §7 Layer 3 step 0).
    pub fn is_owned(&self, ty: &str) -> bool {
        let Some(r) = self.rel(ty) else { return false };
        let s = self.root_of(&r.start_label);
        let e = self.root_of(&r.end_label);
        match (s, e) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }

    /// Whether `label` should be indexed after the load, honouring an explicit
    /// setting and otherwise deriving it from ownership.
    pub fn should_index(&self, label: &str) -> bool {
        match self.node(label) {
            Some(d) => d.indexed.unwrap_or_else(|| d.owner.is_none()),
            None => false,
        }
    }

    /// Walk the ownership chain to the root label. A label with no owner is its
    /// own root; a dimension label has no root (it is shared).
    pub fn root_of(&self, label: &str) -> Option<String> {
        let mut cur = label.to_string();
        for _ in 0..16 {
            let def = self.node(&cur)?;
            if def.dimension {
                return None;
            }
            match &def.owner {
                Some(o) => cur = o.from.clone(),
                None => return Some(cur),
            }
        }
        None // cycle guard
    }
}
