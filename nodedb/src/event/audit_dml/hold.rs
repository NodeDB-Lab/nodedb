// SPDX-License-Identifier: BUSL-1.1

//! Hand a delivered batch's audit records to the Control Plane recorder.
//!
//! The Event Plane does no storage I/O, so it never records an audit entry itself.
//! It sends the batch over the recorder's bounded channel and awaits the answer.
//! A full channel makes the await wait, which slows the consumer.
//! The ring then fills, and the Event Plane's ring backpressure and WAL catch-up apply.
//! No record is dropped, and no thread blocks.
//!
//! A batch that is not durable holds the consumer here, so its watermark holds too.
//! The retry waits with a backoff, and each attempt runs on the blocking pool.
//! A crash or a shutdown during the retry leaves the events above the watermark.
//! WAL catch-up then delivers them again, and the audit ledger removes the duplicates.

use std::sync::Arc;
use std::time::Duration;

use tracing::error;

use crate::control::security::audit::PendingAudit;
use crate::control::security::audit::recorder::{BatchCommit, RecordFailure};
use crate::control::state::SharedState;

/// First wait before a retry of a batch that is not durable.
const RETRY_BACKOFF_MIN: Duration = Duration::from_millis(10);

/// Longest wait between retries of a batch that is not durable.
const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Record `records` through the Control Plane recorder. Returns once every one is durable.
///
/// The caller awaits this before its watermark passes the batch.
/// So a crash before the answer leaves the events above the watermark, and WAL catch-up delivers them again.
/// A batch the disk or the catalog refuses is retried until it lands, as a trigger action's hold is.
pub async fn hold_audits(state: &Arc<SharedState>, records: Vec<PendingAudit>) {
    if records.is_empty() {
        return;
    }
    let mut outcome = state.audit_recorder().record(records).await;
    let mut backoff = RETRY_BACKOFF_MIN;
    while let Err(failure) = outcome {
        error!(
            backoff_ms = backoff.as_millis() as u64,
            failure = failure_name(&failure),
            "audit batch is not durable; the watermark holds, retrying"
        );
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RETRY_BACKOFF_MAX);
        outcome = match failure {
            RecordFailure::Unrecorded(records) => record_on_blocking_pool(state, records).await,
            RecordFailure::NotDurable { through_seq } => {
                settle_on_blocking_pool(state, through_seq).await
            }
        };
    }
}

fn failure_name(failure: &RecordFailure) -> &'static str {
    match failure {
        RecordFailure::Unrecorded(_) => "unrecorded",
        RecordFailure::NotDurable { .. } => "not_durable",
    }
}

/// Record a batch no attempt has staged. Its answer has the same three states as the recorder's.
///
/// The recorder is gone, or its batch stopped before staging, or the audit buffer is full.
/// The attempt goes to the blocking pool, so this Event Plane task still does no storage I/O.
async fn record_on_blocking_pool(
    state: &Arc<SharedState>,
    records: Vec<PendingAudit>,
) -> Result<(), RecordFailure> {
    let records = Arc::new(records);
    let commit = BatchCommit::default();
    let task_state = Arc::clone(state);
    let task_records = Arc::clone(&records);
    let task_commit = commit.clone();
    let attempt = tokio::task::spawn_blocking(move || {
        task_state.record_pending_audits(&task_records, &task_commit);
    })
    .await;
    if let Err(e) = attempt {
        error!(error = %e, "audit fallback recording panicked");
    }
    commit.outcome(records)
}

/// Ask for a flush that commits a staged batch to the catalog. A commit makes the batch durable.
///
/// A retry never records the batch again, so the audit log holds it once.
async fn settle_on_blocking_pool(
    state: &Arc<SharedState>,
    through_seq: u64,
) -> Result<(), RecordFailure> {
    let task_state = Arc::clone(state);
    let attempt =
        tokio::task::spawn_blocking(move || task_state.settle_audit_through(through_seq)).await;
    match attempt {
        Ok(true) => Ok(()),
        Ok(false) => Err(RecordFailure::NotDurable { through_seq }),
        Err(e) => {
            error!(error = %e, through_seq, "audit settle task panicked");
            Err(RecordFailure::NotDurable { through_seq })
        }
    }
}

#[cfg(test)]
#[path = "hold_tests.rs"]
mod tests;
