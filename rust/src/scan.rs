//! Phase 1: index input files into deterministic, re-readable chunks.
//!
//! A chunk is a newline-aligned byte range of one file. That is what makes a
//! replayed batch byte-identical to the original, which is what lets the ledger
//! recovery in ../PLAN.md §4 reconstruct a committed batch's keys.

use crate::config::Config;
use crate::control::{Chunk, Control, State, batch_id};
use anyhow::{Context, Result};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

pub fn run(cfg: &Config) -> Result<()> {
    let ctl = Control::open(&cfg.path(&cfg.storage.control_db))?;
    ctl.set_meta("run", &cfg.run.name)?;

    let mut total_node_rows = 0i64;
    let mut total_rel_rows = 0i64;

    for src in &cfg.nodes {
        let files = cfg.expand(&src.files)?;
        if files.is_empty() {
            tracing::warn!("label {}: no files matched {:?}", src.label, src.files);
        }
        for f in files {
            // A CSV's first line is a header, not data: start chunking after it
            // so no chunk ever contains it and row counts stay honest.
            let skip = if src.is_csv() { header_len(&f)? } else { 0 };
            // A bridge label resolves its endpoints from the id map, so it must
            // load after the labels it points at. Wave 1 vs wave 0 enforces it.
            let wave = if src.bridge.is_some() { 1 } else { 0 };
            let n = index_file(
                cfg,
                &ctl,
                "nodes",
                &src.label,
                &f,
                cfg.batching.node_batch_rows,
                wave,
                0,
                skip,
            )?;
            total_node_rows += n;
        }
    }

    for src in &cfg.relationships {
        let files = cfg.expand(&src.files)?;
        if files.is_empty() {
            tracing::warn!("type {}: no files matched {:?}", src.rel_type, src.files);
        }
        for f in files {
            // Waves and partitions are assigned later, by the planner, once the
            // id map exists and ownership is known.
            let n = index_file(
                cfg,
                &ctl,
                "rels_src",
                &src.rel_type,
                &f,
                cfg.batching.rel_batch_rows,
                0,
                0,
                0,
            )?;
            total_rel_rows += n;
        }
    }

    tracing::info!(
        "scan complete: {} node rows, {} relationship rows",
        total_node_rows,
        total_rel_rows
    );
    Ok(())
}

/// Split one file into newline-aligned chunks of at most `batch_rows` lines.
#[allow(clippy::too_many_arguments)]
fn index_file(
    cfg: &Config,
    ctl: &Control,
    phase: &str,
    entity: &str,
    path: &Path,
    batch_rows: usize,
    wave: i64,
    partition: i64,
    skip_bytes: u64,
) -> Result<i64> {
    use std::io::Seek;
    let mut f = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    if skip_bytes > 0 {
        f.seek(std::io::SeekFrom::Start(skip_bytes))?;
    }
    let mut reader = BufReader::with_capacity(1 << 20, f);

    let file_s = path.to_string_lossy().to_string();
    let mut offset: u64 = skip_bytes;
    let mut chunk_start: u64 = skip_bytes;
    let mut rows_in_chunk: i64 = 0;
    let mut total: i64 = 0;
    let mut line = Vec::new();

    loop {
        line.clear();
        let n = reader.read_until(b'\n', &mut line)?;
        if n == 0 {
            break;
        }
        offset += n as u64;
        // Skip blank lines so they never count toward an expected row total.
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        rows_in_chunk += 1;
        total += 1;

        if rows_in_chunk as usize >= batch_rows {
            emit(ctl, cfg, phase, entity, &file_s, chunk_start, offset, rows_in_chunk, wave, partition)?;
            chunk_start = offset;
            rows_in_chunk = 0;
        }
    }
    if rows_in_chunk > 0 {
        emit(ctl, cfg, phase, entity, &file_s, chunk_start, offset, rows_in_chunk, wave, partition)?;
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
fn emit(
    ctl: &Control,
    cfg: &Config,
    phase: &str,
    entity: &str,
    file: &str,
    start: u64,
    end: u64,
    rows: i64,
    wave: i64,
    partition: i64,
) -> Result<()> {
    let bid = batch_id(&cfg.run.name, phase, file, start, end);
    ctl.put_chunk(&Chunk {
        batch_id: bid,
        phase: phase.to_string(),
        entity: entity.to_string(),
        file: file.to_string(),
        start_off: start,
        end_off: end,
        rows,
        state: State::Pending,
        attempts: 0,
        wave,
        partition,
    })
}

/// Read a chunk's byte range back and parse it as JSON Lines.
pub fn read_chunk(file: &str, start: u64, end: u64) -> Result<Vec<serde_json::Value>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = File::open(file).with_context(|| format!("opening {file}"))?;
    f.seek(SeekFrom::Start(start))?;
    let mut buf = vec![0u8; (end - start) as usize];
    f.read_exact(&mut buf)?;

    let mut out = Vec::new();
    for (i, l) in buf.split(|b| *b == b'\n').enumerate() {
        if l.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        let v: serde_json::Value = serde_json::from_slice(l)
            .with_context(|| format!("{file}: bad JSON at chunk offset {start}, line {i}"))?;
        out.push(v);
    }
    Ok(out)
}


/// Byte length of a CSV header line, including its newline.
pub fn header_len(path: &Path) -> Result<u64> {
    let f = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let mut r = BufReader::new(f);
    let mut line = Vec::new();
    let n = r.read_until(b'\n', &mut line)?;
    Ok(n as u64)
}

/// Column names from a CSV header.
pub fn csv_header(path: &str) -> Result<Vec<String>> {
    let f = File::open(path).with_context(|| format!("opening {path}"))?;
    let mut r = BufReader::new(f);
    let mut line = String::new();
    use std::io::BufRead as _;
    r.read_line(&mut line)?;
    Ok(line.trim_end().split(',').map(|s| s.trim().to_string()).collect())
}

/// Read a chunk of CSV as raw column vectors, one per row.
///
/// Deliberately not a full CSV parser: these columns are machine-generated and
/// contain no embedded separators or quotes. A real parser would be the right
/// call for arbitrary input.
pub fn read_csv_chunk(file: &str, start: u64, end: u64) -> Result<Vec<Vec<String>>> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = File::open(file).with_context(|| format!("opening {file}"))?;
    f.seek(SeekFrom::Start(start))?;
    let mut buf = vec![0u8; (end - start) as usize];
    f.read_exact(&mut buf)?;

    let mut out = Vec::new();
    for l in buf.split(|b| *b == b'\n') {
        if l.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        let s = std::str::from_utf8(l).with_context(|| format!("{file}: invalid utf-8"))?;
        out.push(s.trim_end().split(',').map(|x| x.to_string()).collect());
    }
    Ok(out)
}
