//! Wave and partition planning (../PLAN.md §7).
//!
//! The classification that does the work: a relationship type whose endpoints are
//! both owned by the same root entity can be grouped by that owner, giving zero
//! contention *by construction* — no two transactions share a node. Everything
//! else faces a shared dimension and needs the dimension side partitioned instead.

use crate::config::Config;
use crate::model::Model;
use anyhow::Result;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionBy {
    /// Group by owning root entity: provably disjoint partitions.
    Owner,
    /// Partition by the supernode-prone side.
    End,
    Start,
}

impl fmt::Display for PartitionBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PartitionBy::Owner => write!(f, "owner"),
            PartitionBy::End => write!(f, "end"),
            PartitionBy::Start => write!(f, "start"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TypePlan {
    pub rel_type: String,
    pub wave: i64,
    pub partition_by: PartitionBy,
    pub partitions: i64,
    pub owned: bool,
    pub reason: String,
}

pub fn plan(cfg: &Config, model: &Model) -> Vec<TypePlan> {
    let partitions = (cfg.concurrency.rel_workers as i64 * 4).max(4);
    let mut out = Vec::new();

    for src in &cfg.relationships {
        let ty = &src.rel_type;
        let owned = model.is_owned(ty);

        let (wave, by, reason) = if owned {
            let root = model
                .rel(ty)
                .and_then(|r| model.root_of(&r.start_label))
                .unwrap_or_else(|| "root".into());
            (
                1,
                PartitionBy::Owner,
                format!("both endpoints owned by {root}; zero contention by construction"),
            )
        } else {
            let hot = model
                .rel(ty)
                .and_then(|r| r.hot_side.clone())
                .unwrap_or_else(|| "end".into());
            let by = if hot == "start" {
                PartitionBy::Start
            } else {
                PartitionBy::End
            };
            let dim = model
                .rel(ty)
                .map(|r| {
                    if by == PartitionBy::End {
                        r.end_label.clone()
                    } else {
                        r.start_label.clone()
                    }
                })
                .unwrap_or_default();
            (
                2,
                by,
                format!("shared dimension {dim}; partition by the hot side to keep each supernode on one worker"),
            )
        };

        out.push(TypePlan {
            rel_type: ty.clone(),
            wave,
            partition_by: by,
            partitions,
            owned,
            reason,
        });
    }

    out.sort_by_key(|p| (p.wave, p.rel_type.clone()));
    out
}

pub fn load_model(cfg: &Config) -> Result<Model> {
    match &cfg.run.model {
        Some(m) => Model::load(&cfg.path(m)),
        None => {
            tracing::warn!("no model file configured; every type will be treated as shared-facing");
            Ok(Model::default())
        }
    }
}

pub fn show(cfg: &Config) -> Result<()> {
    let model = load_model(cfg)?;
    let plans = plan(cfg, &model);

    let mut wave = -1i64;
    for p in &plans {
        if p.wave != wave {
            wave = p.wave;
            let kind = if p.owned {
                "owned — grouped by owner, co-scheduled, zero contention"
            } else {
                "shared-facing — partitioned by dimension side"
            };
            println!("\nwave {wave}: {kind}");
        }
        println!(
            "  {:<18} partition_by={:<6} partitions={:<4} {}",
            p.rel_type, p.partition_by, p.partitions, p.reason
        );
    }
    println!();
    Ok(())
}
