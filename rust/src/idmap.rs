//! The nodeKey -> Neo4j elementId map.
//!
//! ../PLAN.md §5 specifies DuckDB for this, because at the 1B tier relationship
//! resolution is a bulk out-of-core join. This slice implements the `small` tier
//! behind the same `IdResolver` boundary: an in-memory hash map with an append-only
//! JSONL spill for durability and resume. Swapping in DuckDB (or Spark, per
//! spark/PLAN.md) means implementing this one trait.

use anyhow::{Context, Result};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

/// Where an id-map entry came from. Day-1 routing depends on it: a
/// relationship between two pre-existing nodes may already exist, while one
/// touching anything created in this run cannot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// Created by this tool during some load.
    Loaded,
    /// Read back from the database by `sync-ids`, or carried over from an
    /// earlier run's map. Pre-dates the current run.
    PreExisting,
}

impl Origin {
    fn as_str(self) -> &'static str {
        match self {
            Origin::Loaded => "L",
            Origin::PreExisting => "P",
        }
    }
    fn parse(s: &str) -> Origin {
        if s == "P" { Origin::PreExisting } else { Origin::Loaded }
    }
}

pub trait IdResolver {
    fn put(&mut self, key: &str, element_id: &str);
    fn get(&self, key: &str) -> Option<&str>;
    fn len(&self) -> usize;
    fn flush(&mut self) -> Result<()>;
}

pub struct MemoryResolver {
    map: HashMap<String, (String, Origin)>,
    path: PathBuf,
    writer: Option<BufWriter<File>>,
    /// Entries replayed from disk at startup pre-date this run by definition.
    replayed: bool,
}

impl MemoryResolver {
    /// A token identifying *this* id map instance.
    ///
    /// Element ids are reused by Neo4j after deletion, so "do these ids exist?"
    /// cannot detect a resolved dataset built against a previous load — the stale
    /// ids happily match different nodes. A generation token can: it is created
    /// with the map, carried through the Spark handoff in `manifest.json`, and
    /// compared on import.
    pub fn generation(path: &Path) -> Result<String> {
        let gen_path = path.with_extension("generation");
        if let Ok(s) = std::fs::read_to_string(&gen_path) {
            let s = s.trim().to_string();
            if !s.is_empty() {
                return Ok(s);
            }
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let token = blake3::hash(format!("{nanos}-{}", std::process::id()).as_bytes())
            .to_hex()[..16]
            .to_string();
        if let Some(d) = gen_path.parent() {
            std::fs::create_dir_all(d).ok();
        }
        std::fs::write(&gen_path, &token)
            .with_context(|| format!("writing {}", gen_path.display()))?;
        Ok(token)
    }

    /// Open the map discarding anything already on disk.
    ///
    /// Day-1 must not inherit a Day-0 map. Arbitrary changes may have happened
    /// in between — other writers, deletions, a restore — and **Neo4j reuses
    /// element ids after deletion**, so a stale entry does not merely go
    /// missing: it can point at a different node that now occupies the same id.
    /// Attaching relationships through it would corrupt the graph silently.
    /// The only safe Day-1 map is one read fresh from the database.
    pub fn open_fresh(path: &Path) -> Result<Self> {
        if let Some(d) = path.parent() {
            std::fs::create_dir_all(d).ok();
        }
        std::fs::remove_file(path).ok();
        Self::open(path)
    }

    /// Open the map, replaying any existing spill file. Replay is what makes a
    /// resumed run see the ids captured by earlier runs.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(d) = path.parent() {
            std::fs::create_dir_all(d).ok();
        }
        let mut map = HashMap::new();
        if path.exists() {
            let f = File::open(path)
                .with_context(|| format!("reading id map {}", path.display()))?;
            for line in BufReader::new(f).lines() {
                let line = line?;
                if line.is_empty() {
                    continue;
                }
                // key\telementId — tab-separated keeps parsing trivial and fast.
                // key \t elementId [\t origin] — origin absent in maps written
                // before Day-1 support; those entries pre-date this run anyway.
                let mut parts = line.split('\t');
                if let (Some(k), Some(v)) = (parts.next(), parts.next()) {
                    let o = parts.next().map(Origin::parse).unwrap_or(Origin::PreExisting);
                    map.insert(k.to_string(), (v.to_string(), o));
                }
            }
        }
        let writer = BufWriter::new(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .with_context(|| format!("opening id map {}", path.display()))?,
        );
        let replayed = !map.is_empty();
        Ok(Self {
            map,
            path: path.to_path_buf(),
            writer: Some(writer),
            replayed,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn contains(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }

    /// True when this id map was replayed from a previous run.
    pub fn is_incremental(&self) -> bool {
        self.replayed
    }

    pub fn origin(&self, key: &str) -> Option<Origin> {
        self.map.get(key).map(|(_, o)| *o)
    }

    /// Record an id read back from the database rather than created here.
    pub fn put_existing(&mut self, key: &str, element_id: &str) {
        self.insert(key, element_id, Origin::PreExisting);
    }

    fn insert(&mut self, key: &str, element_id: &str, o: Origin) {
        if self
            .map
            .insert(key.to_string(), (element_id.to_string(), o))
            .is_none()
            && let Some(w) = self.writer.as_mut()
        {
            let _ = writeln!(w, "{key}\t{element_id}\t{}", o.as_str());
        }
    }

    pub fn count_by_origin(&self) -> (usize, usize) {
        let pre = self.map.values().filter(|(_, o)| *o == Origin::PreExisting).count();
        (self.map.len() - pre, pre)
    }
}

impl IdResolver for MemoryResolver {
    fn put(&mut self, key: &str, element_id: &str) {
        self.insert(key, element_id, Origin::Loaded);
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(|(s, _)| s.as_str())
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(w) = self.writer.as_mut() {
            w.flush()?;
        }
        Ok(())
    }
}

impl Drop for MemoryResolver {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}
