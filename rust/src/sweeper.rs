//! Background deletion of committed ledger markers.
//!
//! The ledger's job ends the moment a batch is durably recorded as COMMITTED in
//! the local store. Keeping the marker after that costs Neo4j storage and, at a
//! few billion entities, becomes a meaningful fraction of the write load itself.
//!
//! So markers are swept continuously, which keeps the ledger's resident size
//! proportional to *in-flight* work rather than to the whole run. Deletes are
//! batched into one transaction per slice, so the amortised cost per batch is
//! far below the cost of the array it replaces.
//!
//! **The ordering invariant this depends on:** a marker is only ever enqueued
//! here *after* the local store records COMMITTED. That is what makes
//! "marker absent and not locally committed" mean "did not commit" rather than
//! "committed and already swept".

use crate::neo::Neo;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

pub struct Sweeper {
    tx: Option<mpsc::UnboundedSender<String>>,
    handle: Option<JoinHandle<usize>>,
}

impl Sweeper {
    /// `enabled = false` keeps every marker, which is what
    /// `recover_from_ledger` needs: the ledger becomes the durable record and
    /// must therefore be complete.
    pub fn start(neo: Neo, every: usize, enabled: bool) -> Self {
        if !enabled {
            return Self { tx: None, handle: None };
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        let slice = every.max(1);

        let handle = tokio::spawn(async move {
            let mut pending: Vec<String> = Vec::with_capacity(slice);
            let mut deleted = 0usize;

            loop {
                let got = rx.recv().await;
                match got {
                    Some(id) => {
                        pending.push(id);
                        // Opportunistically drain whatever else is queued.
                        while let Ok(more) = rx.try_recv() {
                            pending.push(more);
                            if pending.len() >= slice {
                                break;
                            }
                        }
                        if pending.len() >= slice {
                            if neo.delete_markers(&pending).await.is_ok() {
                                deleted += pending.len();
                            }
                            pending.clear();
                        }
                    }
                    None => {
                        // Channel closed: flush and finish.
                        if !pending.is_empty() && neo.delete_markers(&pending).await.is_ok() {
                            deleted += pending.len();
                        }
                        return deleted;
                    }
                }
            }
        });

        Self {
            tx: Some(tx),
            handle: Some(handle),
        }
    }

    /// Enqueue a marker for deletion. Call only after the local COMMITTED record
    /// is durable.
    pub fn sweep(&self, batch_id: &str) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(batch_id.to_string());
        }
    }

    /// Close the channel and wait for the final flush.
    pub async fn finish(mut self) -> usize {
        self.tx.take();
        match self.handle.take() {
            Some(h) => h.await.unwrap_or(0),
            None => 0,
        }
    }
}
