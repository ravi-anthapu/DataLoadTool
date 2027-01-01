//! `dlt` — bulk loader for Neo4j.
//!
//! See ../PLAN.md for the full design. This binary implements the Day-0 vertical slice:
//! scan -> node load (exactly-once) -> resolve -> relationship load -> verify -> finalize.

mod chain;
mod config;
mod control;
mod datagen;
mod incremental;
mod doctor;
mod idmap;
mod model;
mod neo;
mod nodes;
mod parquet_io;
mod planner;
mod record;
mod rels;
mod resolve;
mod scan;
mod sweeper;
mod verify;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "dlt", version, about = "Bulk-load large datasets into Neo4j")]
struct Cli {
    /// Path to dlt.toml
    #[arg(short, long, global = true, default_value = "dlt.toml")]
    config: PathBuf,

    /// Increase log verbosity
    #[arg(short, long, global = true)]
    verbose: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate the M0 assumptions against the live server
    Doctor,

    /// Generate synthetic test data (patient-journey model)
    Gen {
        /// Output directory
        #[arg(long, default_value = "data")]
        out: PathBuf,
        /// Number of patients
        #[arg(long, default_value_t = 1000)]
        patients: usize,
        /// Encounters per patient
        #[arg(long, default_value_t = 10)]
        encounters: usize,
        /// Number of distinct diagnosis nodes (the shared dimension)
        #[arg(long, default_value_t = 50)]
        diagnoses: usize,
    },

    /// Index input files into deterministic, re-readable chunks
    Scan,

    /// Load nodes with CREATE, capturing nodeKey -> elementId
    LoadNodes,

    /// Join relationship rows against the id map
    Resolve,

    /// Register Spark-produced resolved Parquet for loading
    ///
    /// The writer half of the hybrid (see spark/PLAN.md). Spark does the join;
    /// this imports its output so `load-rels` can write it to Neo4j.
    ImportResolved {
        /// Directory written by `dlt-spark resolve`
        #[arg(long)]
        input: PathBuf,
    },

    /// Load relationships, wave by wave
    LoadRels,

    /// Run every phase in order
    Load,

    /// Resume an interrupted run
    Resume,

    /// Reconcile counts against the inputs
    Verify,

    /// Delete the batch ledger, then create post-load indexes
    ///
    /// Indexes only the labels that are actually looked up. Temporal labels
    /// (those with an `owner` in model.json) are skipped — see PLAN.md §9.
    Finalize {
        /// Actually create the indexes. Without this, they are only listed.
        #[arg(long)]
        create_indexes: bool,
    },

    /// Delete all data created by this tool (destructive; asks for --yes)
    Reset {
        #[arg(long)]
        yes: bool,
    },

    /// Show the planned waves and partitioning without loading
    Plan,

    /// Rebuild the key -> id map from nodes already in the database (Day-1)
    ///
    /// Needed only when the persisted id map is unavailable. Requires
    /// pk_field and surrogate_template on each [[nodes]] source.
    SyncIds {
        /// Scan every node of each configured label instead of resolving only
        /// the keys this feed references.
        ///
        /// Only for first adoption against a graph loaded by something else.
        /// An incremental feed should never need it: cost becomes proportional
        /// to the graph rather than to the feed.
        #[arg(long)]
        full: bool,
    },

    /// Emit a machine-readable record of what the last run actually did
    ///
    /// Feeds the advisor's registry (AGENT-PLAN.md §9). Reports measurements
    /// and conditions; draws no conclusions.
    RunRecord,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    tracing_subscriber::fmt()
        .with_max_level(if cli.verbose {
            tracing::Level::DEBUG
        } else {
            tracing::Level::INFO
        })
        .with_target(false)
        .without_time()
        .init();

    // `gen` needs no config file, so handle it before loading one.
    if let Command::Gen {
        out,
        patients,
        encounters,
        diagnoses,
    } = &cli.command
    {
        return datagen::generate(out, *patients, *encounters, *diagnoses);
    }

    let cfg = config::Config::load(&cli.config)?;

    match cli.command {
        Command::Gen { .. } => unreachable!("handled above"),
        Command::Doctor => doctor::run(&cfg).await,
        Command::Scan => scan::run(&cfg),
        Command::LoadNodes => nodes::run(&cfg).await,
        Command::Resolve => resolve::run(&cfg),
        Command::ImportResolved { input } => resolve::import_resolved(&cfg, &input),
        Command::LoadRels => rels::run(&cfg).await,
        Command::Plan => planner::show(&cfg),
        Command::RunRecord => record::run(&cfg),
        Command::SyncIds { full } => incremental::sync_ids(&cfg, full).await,
        Command::Verify => verify::run(&cfg).await,
        Command::Finalize { create_indexes } => verify::finalize(&cfg, create_indexes).await,
        Command::Reset { yes } => verify::reset(&cfg, yes).await,
        Command::Load | Command::Resume => {
            scan::run(&cfg)?;
            nodes::run(&cfg).await?;
            resolve::run(&cfg)?;
            rels::run(&cfg).await?;
            verify::run(&cfg).await
        }
    }
}
