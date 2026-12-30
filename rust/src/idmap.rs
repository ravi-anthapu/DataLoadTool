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

pub trait IdResolver {
    fn put(&mut self, key: &str, element_id: &str);
    fn get(&self, key: &str) -> Option<&str>;
    fn len(&self) -> usize;
    fn flush(&mut self) -> Result<()>;
}

pub struct MemoryResolver {
    map: HashMap<String, String>,
    path: PathBuf,
    writer: Option<BufWriter<File>>,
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
                if let Some((k, v)) = line.split_once('\t') {
                    map.insert(k.to_string(), v.to_string());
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
        Ok(Self {
            map,
            path: path.to_path_buf(),
            writer: Some(writer),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn contains(&self, key: &str) -> bool {
        self.map.contains_key(key)
    }
}

impl IdResolver for MemoryResolver {
    fn put(&mut self, key: &str, element_id: &str) {
        if self.map.insert(key.to_string(), element_id.to_string()).is_none()
            && let Some(w) = self.writer.as_mut()
        {
            let _ = writeln!(w, "{key}\t{element_id}");
        }
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.map.get(key).map(|s| s.as_str())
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
