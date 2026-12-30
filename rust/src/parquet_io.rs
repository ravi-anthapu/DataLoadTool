//! Reading Spark-produced resolved relationship Parquet.
//!
//! This is the writer side of the handoff contract in ../../spark/PLAN.md §3:
//!
//!     staged/resolved/<REL_TYPE>/wave=<n>/part=<k>/*.parquet
//!     columns: s (string), e (string), props (string, nullable JSON)
//!
//! Batch identity for a Parquet chunk is `(file, row_offset, row_count)` rather
//! than a byte range. The property that matters is unchanged: a chunk is
//! deterministically re-readable, which is what the exactly-once protocol in
//! ../PLAN.md §4 depends on. Parquet files are immutable once committed and row
//! order within a file is fixed, so a row range reproduces exactly.

use anyhow::{Context, Result};
use arrow::array::{Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{Value, json};
use std::fs::File;
use std::path::Path;

/// Total rows in a Parquet file, read from its footer (no data pages touched).
pub fn row_count(path: &Path) -> Result<i64> {
    let f = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let reader = SerializedFileReader::new(f)
        .with_context(|| format!("reading parquet footer of {}", path.display()))?;
    Ok(reader.metadata().file_metadata().num_rows())
}

/// Read `count` rows starting at `offset`, as the same row shape the JSONL path
/// produces, so the loader is agnostic to which side generated the data.
pub fn read_rows(path: &str, offset: i64, count: i64) -> Result<Vec<Value>> {
    let f = File::open(path).with_context(|| format!("opening {path}"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(f)
        .with_context(|| format!("opening parquet {path}"))?;

    let schema = builder.schema().clone();
    let has_props = schema.column_with_name("props").is_some();

    let reader = builder
        .with_offset(offset as usize)
        .with_limit(count as usize)
        .with_batch_size(8192)
        .build()
        .with_context(|| format!("building parquet reader for {path}"))?;

    let mut out = Vec::with_capacity(count as usize);
    for batch in reader {
        let batch = batch.with_context(|| format!("reading {path}"))?;

        let s = str_col(&batch, "s", path)?;
        let e = str_col(&batch, "e", path)?;
        let p = if has_props {
            Some(str_col(&batch, "props", path)?)
        } else {
            None
        };

        for i in 0..batch.num_rows() {
            // Properties arrive as a JSON string column: Spark did the parsing
            // once at resolve time, and this is the only place it is reinflated.
            let props = match &p {
                Some(c) if !c.is_null(i) => {
                    serde_json::from_str::<Value>(c.value(i)).unwrap_or_else(|_| json!({}))
                }
                _ => json!({}),
            };
            out.push(json!({ "s": s.value(i), "e": e.value(i), "props": props }));
        }
    }
    Ok(out)
}

fn str_col<'a>(
    batch: &'a arrow::record_batch::RecordBatch,
    name: &str,
    path: &str,
) -> Result<&'a StringArray> {
    let col = batch
        .column_by_name(name)
        .with_context(|| format!("{path}: parquet is missing required column `{name}`"))?;
    col.as_any()
        .downcast_ref::<StringArray>()
        .with_context(|| format!("{path}: column `{name}` is not a string column"))
}

/// Does this chunk live in a Parquet file?
pub fn is_parquet(file: &str) -> bool {
    file.ends_with(".parquet")
}

/// Pull `wave=<n>` and `part=<k>` out of a Spark partitioned output path.
/// Returns `(wave, partition)`, defaulting to `(1, 0)` when absent.
pub fn wave_part_from_path(path: &Path) -> (i64, i64) {
    let mut wave = 1i64;
    let mut part = 0i64;
    for c in path.components() {
        let s = c.as_os_str().to_string_lossy();
        if let Some(v) = s.strip_prefix("wave=") {
            wave = v.parse().unwrap_or(1);
        } else if let Some(v) = s.strip_prefix("part=") {
            part = v.parse().unwrap_or(0);
        }
    }
    (wave, part)
}

/// The relationship type is the directory immediately under the resolved root.
pub fn rel_type_from_path(root: &Path, path: &Path) -> Option<String> {
    let rel = path.strip_prefix(root).ok()?;
    rel.components()
        .next()
        .map(|c| c.as_os_str().to_string_lossy().to_string())
}
