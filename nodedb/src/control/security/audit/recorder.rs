// SPDX-License-Identifier: BUSL-1.1

//! Bounded hand-off of audit records to a Control Plane recorder task.
//!
//! Recording an entry appends the audit WAL and can wait for a flush.
//! The Event Plane must do neither, so it hands its records to this recorder.
//! The channel is bounded. A full channel makes the sender's `await` wait, and no record is dropped.
//! That wait slows the Event Plane consumer, and its ring backpressure then applies.
//! The sender gets an answer once the recorder finished with its batch.
//! The answer is `Ok` only when every record of the batch is durable.
//! So the Event Plane watermark never passes an event whose audit record is not durable.
//!
//! The recorder records a whole batch in one call, so the batch costs one WAL sync.
//! A batch ends in one of three states, and the sender reads which one:
//! durable, staged in the log with no durable WAL record, or not recorded at all.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nodedb_types::DatabaseId;
use tokio::sync::{mpsc, oneshot};
use tracing::error;

use super::event::AuditEvent;
use crate::types::TenantId;

/// Batches the recorder channel holds before a sender waits.
pub const RECORDER_CHANNEL_CAPACITY: usize = 64;

/// One audit record waiting to be recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingAudit {
    pub event: AuditEvent,
    pub tenant_id: Option<TenantId>,
    pub database_id: Option<DatabaseId>,
    pub source: String,
    pub detail: String,
}

/// Why a batch has no durable answer yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordFailure {
    /// No record of the batch reached the log, so the sender records them again.
    Unrecorded(Vec<PendingAudit>),
    /// The batch is in the log, but its WAL append or sync failed.
    /// It becomes durable once a flush commits it to the catalog. Recording it again duplicates it.
    NotDurable { through_seq: u64 },
}

/// The commit marks of one batch.
///
/// The record callback calls [`Self::mark_staged`] once the batch is in the audit log.
/// It must do so before any later step that can panic, such as the sync wait or export.
/// It calls [`Self::mark_durable`] once the WAL sync covered the batch.
/// A batch with no mark goes back to the sender whole.
#[derive(Clone, Default)]
pub struct BatchCommit(Arc<BatchMarks>);

#[derive(Default)]
struct BatchMarks {
    /// The batch's last seq once it is staged, 0 before that. A log's first seq is 1.
    staged_through: AtomicU64,
    durable: AtomicBool,
}

impl BatchCommit {
    /// Record that the whole batch is in the audit log, ending at `through_seq`.
    pub fn mark_staged(&self, through_seq: u64) {
        self.0.staged_through.store(through_seq, Ordering::Release);
    }

    /// Record that a WAL sync covered the whole batch.
    pub fn mark_durable(&self) {
        self.0.durable.store(true, Ordering::Release);
    }

    fn is_staged(&self) -> bool {
        self.0.staged_through.load(Ordering::Acquire) != 0
    }

    /// The sender's answer for `records`, from the marks the callback left.
    pub fn outcome(&self, records: Arc<Vec<PendingAudit>>) -> Result<(), RecordFailure> {
        if self.0.durable.load(Ordering::Acquire) {
            return Ok(());
        }
        let through_seq = self.0.staged_through.load(Ordering::Acquire);
        if through_seq != 0 {
            return Err(RecordFailure::NotDurable { through_seq });
        }
        Err(RecordFailure::Unrecorded(
            Arc::try_unwrap(records).unwrap_or_else(|shared| shared.as_ref().clone()),
        ))
    }
}

/// Records one whole batch and leaves its marks on the [`BatchCommit`].
/// Returns `false` when it cannot record the batch, which returns the batch to the sender.
pub type RecordBatch = Arc<dyn Fn(&[PendingAudit], &BatchCommit) -> bool + Send + Sync>;

/// Runs once after each staged batch, such as the backpressure wait. It records nothing.
pub type AfterBatch = Arc<dyn Fn() + Send + Sync>;

/// One batch on the channel, with the commit mark and answer the sender reads.
///
/// The sender keeps its own references to `records` and `commit`.
/// So after any failure the sender knows what state the batch is in.
struct AuditBatch {
    records: Arc<Vec<PendingAudit>>,
    commit: BatchCommit,
    finished: oneshot::Sender<()>,
}

/// Sender side of the recorder channel.
pub struct AuditRecorder {
    tx: mpsc::Sender<AuditBatch>,
}

impl AuditRecorder {
    /// Spawn the recorder task on the current Tokio runtime.
    ///
    /// The task records batches in arrival order, one whole batch per call, on the blocking pool.
    /// It ends when every sender is dropped.
    pub fn spawn(capacity: usize, record_batch: RecordBatch, after_batch: AfterBatch) -> Self {
        let (tx, mut rx) = mpsc::channel::<AuditBatch>(capacity.max(1));
        tokio::spawn(async move {
            while let Some(AuditBatch {
                records,
                commit,
                finished,
            }) = rx.recv().await
            {
                let record_batch = Arc::clone(&record_batch);
                let after_batch = Arc::clone(&after_batch);
                let outcome = tokio::task::spawn_blocking(move || {
                    if record_batch(&records, &commit) && commit.is_staged() {
                        after_batch();
                    }
                })
                .await;
                if let Err(join_error) = outcome {
                    error!(error = %join_error, "audit recorder batch panicked");
                }
                // A sender that stopped waiting no longer needs the answer.
                let _ = finished.send(());
            }
        });
        Self { tx }
    }

    /// Hand `records` to the recorder and wait until it finished with them.
    ///
    /// A full channel makes this wait. The wait yields to the runtime and never blocks a thread.
    /// Returns `Ok` only when every record is durable.
    /// [`RecordFailure::Unrecorded`] gives all of `records` back, so the caller records them another way.
    /// A staged batch is never given back, so no record is recorded twice.
    pub async fn record(&self, records: Vec<PendingAudit>) -> Result<(), RecordFailure> {
        if records.is_empty() {
            return Ok(());
        }
        let records = Arc::new(records);
        let commit = BatchCommit::default();
        let (finished, answer) = oneshot::channel();
        let batch = AuditBatch {
            records: Arc::clone(&records),
            commit: commit.clone(),
            finished,
        };
        // A closed channel, a refused batch, or a task gone before it answered all end here.
        if self.tx.send(batch).await.is_ok() {
            let _ = answer.await;
        }
        commit.outcome(records)
    }
}

#[cfg(test)]
#[path = "recorder_tests.rs"]
mod tests;
