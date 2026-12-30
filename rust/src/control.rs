//! Control plane: the batch state machine, in SQLite.
//!
//! This is the durable record of what has been attempted. The *authority* on what
//! actually committed is the `_DltBatch` ledger in Neo4j — see ../PLAN.md §4. The
//! rule that makes exactly-once work is that a batch is marked INFLIGHT and
//! committed to disk *before* the request is sent, so there is never a window where
//! a batch is in flight but unrecorded.

use anyhow::{Context, Result};
use rusqlite::{Connection, params};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    Pending,
    Inflight,
    Committed,
    Failed,
    Unknown,
}

impl State {
    pub fn as_str(self) -> &'static str {
        match self {
            State::Pending => "PENDING",
            State::Inflight => "INFLIGHT",
            State::Committed => "COMMITTED",
            State::Failed => "FAILED",
            State::Unknown => "UNKNOWN",
        }
    }
    pub fn parse(s: &str) -> State {
        match s {
            "INFLIGHT" => State::Inflight,
            "COMMITTED" => State::Committed,
            "FAILED" => State::Failed,
            "UNKNOWN" => State::Unknown,
            _ => State::Pending,
        }
    }
}

/// One unit of work: a byte range of one file. Deterministically re-readable,
/// which is what lets a replayed batch be byte-identical to the original.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub batch_id: String,
    pub phase: String,
    pub entity: String,
    pub file: String,
    pub start_off: u64,
    pub end_off: u64,
    pub rows: i64,
    pub state: State,
    pub attempts: i64,
    /// Scheduling group: wave for ordering, partition for disjointness.
    pub wave: i64,
    pub partition: i64,
}

pub struct Control {
    conn: Connection,
}

impl Control {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(d) = path.parent() {
            std::fs::create_dir_all(d).ok();
        }
        let conn = Connection::open(path)
            .with_context(|| format!("opening control db {}", path.display()))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS chunk (
                batch_id  TEXT PRIMARY KEY,
                phase     TEXT NOT NULL,
                entity    TEXT NOT NULL,
                file      TEXT NOT NULL,
                start_off INTEGER NOT NULL,
                end_off   INTEGER NOT NULL,
                rows      INTEGER NOT NULL,
                state     TEXT NOT NULL,
                attempts  INTEGER NOT NULL DEFAULT 0,
                wave      INTEGER NOT NULL DEFAULT 0,
                partition INTEGER NOT NULL DEFAULT 0,
                err       TEXT,
                -- Timing, so a run can produce a throughput curve rather than a
                -- single total. This is what makes the feedback loop in
                -- AGENT-PLAN.md §9 possible: without per-batch timings there is
                -- nothing to compare one load against another with.
                started_ms  INTEGER,
                finished_ms INTEGER
            );
            CREATE INDEX IF NOT EXISTS chunk_phase_state ON chunk(phase, state);
            CREATE INDEX IF NOT EXISTS chunk_sched ON chunk(phase, wave, partition);
            CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);
            "#,
        )?;
        // Best-effort for databases created before timing existed.
        for stmt in [
            "ALTER TABLE chunk ADD COLUMN started_ms INTEGER",
            "ALTER TABLE chunk ADD COLUMN finished_ms INTEGER",
        ] {
            let _ = conn.execute(stmt, []);
        }
        Ok(Self { conn })
    }

    pub fn put_chunk(&self, c: &Chunk) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO chunk
               (batch_id,phase,entity,file,start_off,end_off,rows,state,wave,partition)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
            params![
                c.batch_id,
                c.phase,
                c.entity,
                c.file,
                c.start_off as i64,
                c.end_off as i64,
                c.rows,
                c.state.as_str(),
                c.wave,
                c.partition
            ],
        )?;
        Ok(())
    }

    pub fn set_state(&self, batch_id: &str, st: State, err: Option<&str>) -> Result<()> {
        let fin = if st == State::Committed {
            Some(now_ms())
        } else {
            None
        };
        self.conn.execute(
            "UPDATE chunk
                SET state=?2, err=?3, finished_ms=COALESCE(?4, finished_ms)
              WHERE batch_id=?1",
            params![batch_id, st.as_str(), err, fin],
        )?;
        Ok(())
    }

    /// Per-entity aggregates for the run record.
    ///
    /// Deliberately raw: the agent decides what is interesting, this just
    /// reports what happened.
    pub fn entity_stats(&self) -> Result<Vec<EntityStats>> {
        let mut st = self.conn.prepare(
            "SELECT phase, entity, wave,
                    COUNT(*)                        AS chunks,
                    COALESCE(SUM(rows),0)           AS rows,
                    SUM(state='COMMITTED')          AS committed,
                    SUM(state!='COMMITTED')         AS incomplete,
                    COALESCE(MAX(attempts),0)       AS max_attempts,
                    COALESCE(SUM(attempts>1),0)     AS retried,
                    MIN(started_ms)                 AS t0,
                    MAX(finished_ms)                AS t1,
                    COALESCE(SUM(finished_ms-started_ms),0) AS busy_ms
               FROM chunk
              GROUP BY phase, entity, wave
              ORDER BY phase, wave, entity",
        )?;
        let rows = st.query_map([], |r| {
            Ok(EntityStats {
                phase: r.get(0)?,
                entity: r.get(1)?,
                wave: r.get(2)?,
                chunks: r.get(3)?,
                rows: r.get(4)?,
                committed: r.get(5)?,
                incomplete: r.get(6)?,
                max_attempts: r.get(7)?,
                retried: r.get(8)?,
                t0: r.get(9)?,
                t1: r.get(10)?,
                busy_ms: r.get(11)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn get_meta(&self, k: &str) -> Option<String> {
        self.conn
            .query_row("SELECT v FROM meta WHERE k=?1", params![k], |r| r.get(0))
            .ok()
    }

    pub fn all_meta(&self) -> Result<Vec<(String, String)>> {
        let mut st = self.conn.prepare("SELECT k, v FROM meta ORDER BY k")?;
        let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Mark INFLIGHT and bump the attempt counter. Must be durable before the
    /// request leaves the process.
    pub fn mark_inflight(&self, batch_id: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE chunk
                SET state='INFLIGHT',
                    attempts=attempts+1,
                    started_ms=COALESCE(started_ms, ?2)
              WHERE batch_id=?1",
            params![batch_id, now_ms()],
        )?;
        Ok(())
    }

    /// Chunks still needing work: anything not COMMITTED.
    pub fn todo(&self, phase: &str) -> Result<Vec<Chunk>> {
        let mut st = self.conn.prepare(
            "SELECT batch_id,phase,entity,file,start_off,end_off,rows,state,attempts,wave,partition
               FROM chunk WHERE phase=?1 AND state!='COMMITTED'
              ORDER BY wave, partition, file, start_off",
        )?;
        let rows = st.query_map(params![phase], Self::row_to_chunk)?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn all(&self, phase: &str) -> Result<Vec<Chunk>> {
        let mut st = self.conn.prepare(
            "SELECT batch_id,phase,entity,file,start_off,end_off,rows,state,attempts,wave,partition
               FROM chunk WHERE phase=?1 ORDER BY wave, partition, file, start_off",
        )?;
        let rows = st.query_map(params![phase], Self::row_to_chunk)?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    fn row_to_chunk(r: &rusqlite::Row) -> rusqlite::Result<Chunk> {
        Ok(Chunk {
            batch_id: r.get(0)?,
            phase: r.get(1)?,
            entity: r.get(2)?,
            file: r.get(3)?,
            start_off: r.get::<_, i64>(4)? as u64,
            end_off: r.get::<_, i64>(5)? as u64,
            rows: r.get(6)?,
            state: State::parse(&r.get::<_, String>(7)?),
            attempts: r.get(8)?,
            wave: r.get(9)?,
            partition: r.get(10)?,
        })
    }

    pub fn count(&self, phase: &str, st: State) -> Result<i64> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM chunk WHERE phase=?1 AND state=?2",
            params![phase, st.as_str()],
            |r| r.get(0),
        )?)
    }

    pub fn expected_rows(&self, phase: &str, entity: &str) -> Result<i64> {
        Ok(self.conn.query_row(
            "SELECT COALESCE(SUM(rows),0) FROM chunk WHERE phase=?1 AND entity=?2",
            params![phase, entity],
            |r| r.get(0),
        )?)
    }

    pub fn entities(&self, phase: &str) -> Result<Vec<String>> {
        let mut st = self
            .conn
            .prepare("SELECT DISTINCT entity FROM chunk WHERE phase=?1 ORDER BY entity")?;
        let rows = st.query_map(params![phase], |r| r.get::<_, String>(0))?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn clear_phase(&self, phase: &str) -> Result<()> {
        self.conn
            .execute("DELETE FROM chunk WHERE phase=?1", params![phase])?;
        Ok(())
    }

    pub fn set_meta(&self, k: &str, v: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta(k,v) VALUES(?1,?2) ON CONFLICT(k) DO UPDATE SET v=?2",
            params![k, v],
        )?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct EntityStats {
    pub phase: String,
    pub entity: String,
    pub wave: i64,
    pub chunks: i64,
    pub rows: i64,
    pub committed: i64,
    pub incomplete: i64,
    pub max_attempts: i64,
    pub retried: i64,
    pub t0: Option<i64>,
    pub t1: Option<i64>,
    /// Summed per-batch durations. Divided by wall clock this gives effective
    /// concurrency, which is how you tell "server-bound" from "not enough
    /// workers".
    pub busy_ms: i64,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Content-addressed batch identity (../PLAN.md §4). Stable across runs, so a
/// replay of the same bytes produces the same id and the ledger lookup works.
pub fn batch_id(run: &str, phase: &str, file: &str, start: u64, end: u64) -> String {
    let mut h = blake3::Hasher::new();
    h.update(run.as_bytes());
    h.update(b"\0");
    h.update(phase.as_bytes());
    h.update(b"\0");
    h.update(file.as_bytes());
    h.update(b"\0");
    h.update(&start.to_le_bytes());
    h.update(&end.to_le_bytes());
    h.finalize().to_hex()[..32].to_string()
}
