// SPDX-License-Identifier: BUSL-1.1

//! Record path of the audit log: stage under the audit lock, sync outside it, then publish.
//!
//! Staging allocates seqs, chains hashes, and appends to the WAL sink under the audit lock.
//! So WAL order equals seq order.
//! The sync wait runs with the audit lock released, so concurrent recorders share one fsync.
//! The WAL fsync runs with no WAL mutex held, so an append during an fsync does not wait for it.
//! Publishing moves staged entries into the buffer in seq order, once a sync covers them.
//! A covering sync makes every earlier WAL record durable too.
//! So a caller can publish every staged entry up to its own last seq.
//!
//! An entry whose WAL append or sync failed is still published, so the hash chain stays whole.
//! Its record call returns the error, and the error is reported.
//! The exception is an entry whose append failed while the buffer is full.
//! It has nowhere to live, so it is lost before it takes a seq, and the chain stays whole.
//!
//! An async caller reaches these functions from a Tokio worker.
//! The audit lock wait and the sync wait run in [`hand_off_worker`], so that worker keeps running other tasks.

use std::sync::{Arc, Mutex};

use super::entry::{AuditEntry, hash_entry, now_us};
use super::guard::lock_audit_log;
use super::log::{AuditLog, AuditRecordInput, WalOnlyRange};
use super::wal_sink::AuditWalSink;

/// Run `wait`, a blocking wait, without holding up the other tasks of a Tokio worker.
///
/// On a multi-thread runtime the worker's task queue moves to another thread for the wait.
/// A blocking-pool thread, a plain thread, or a current-thread runtime has no such queue to move.
/// So a current-thread runtime blocks for the wait.
pub fn hand_off_worker<T>(wait: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current().map(|handle| handle.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(wait),
        Ok(_) | Err(_) => wait(),
    }
}

/// A batch appended to the WAL sink and staged, waiting for its sync.
pub struct StagedBatch {
    /// Seq of each entry, in input order.
    seqs: Vec<u64>,
    /// Highest WAL position of the batch, when the sink took it.
    sync_position: Option<u64>,
    sink: Option<Arc<dyn AuditWalSink>>,
    append: crate::Result<()>,
}

impl StagedBatch {
    /// Wait until the batch is durable, then return its seqs with the outcome.
    ///
    /// The caller must not hold the audit lock, so other recorders can stage meanwhile.
    pub fn wait_durable(self) -> (Vec<u64>, crate::Result<()>) {
        let synced = match (self.append, self.sync_position, self.sink) {
            (Err(e), _, _) => Err(e),
            (Ok(()), Some(position), Some(sink)) => sink.sync_through(position),
            (Ok(()), _, _) => Ok(()),
        };
        (self.seqs, synced)
    }

    /// The last seq of the batch, or `None` for an empty batch.
    pub fn last_seq(&self) -> Option<u64> {
        self.seqs.last().copied()
    }
}

impl AuditLog {
    /// Allocate, chain and append `inputs` to the WAL sink, and stage them. No sync runs here.
    ///
    /// The log changes only after the sink returns.
    /// So a panic in the sink leaves the log as it was, with none of the batch staged.
    pub fn stage_batch<'a>(
        &mut self,
        inputs: impl IntoIterator<Item = AuditRecordInput<'a>>,
    ) -> StagedBatch {
        let mut next_seq = self.next_seq;
        let mut last_hash = self.staged_hash.clone();
        let mut entries = Vec::new();
        for input in inputs {
            let entry = AuditEntry {
                seq: next_seq,
                timestamp_us: now_us(),
                event: input.event,
                tenant_id: input.tenant_id,
                database_id: input.database_id,
                auth_user_id: input.auth.user_id.clone(),
                auth_user_name: input.auth.user_name.clone(),
                session_id: input.auth.session_id.clone(),
                source: input.source.to_string(),
                detail: input.detail.to_string(),
                prev_hash: last_hash,
            };
            last_hash = hash_entry(&entry);
            next_seq += 1;
            entries.push(entry);
        }
        if entries.is_empty() {
            return StagedBatch {
                seqs: Vec::new(),
                sync_position: None,
                sink: None,
                append: Ok(()),
            };
        }

        let appended = match &self.wal_sink {
            Some(sink) => sink.append_batch(&entries).map(Some),
            None => Ok(None),
        };
        // A full buffer cannot hold an entry the WAL refused, so the batch ends here.
        // It takes no seq, so the chain stays whole.
        if self.is_full()
            && let Err(e) = &appended
        {
            return StagedBatch {
                seqs: Vec::new(),
                sync_position: None,
                sink: None,
                append: Err(crate::Error::Storage {
                    engine: "audit_log".into(),
                    detail: format!(
                        "{} audit entries are lost: the buffer is full and the audit WAL refused \
                         them ({e}); fix the catalog and the audit WAL directory, then run VERIFY \
                         AUDIT CHAIN",
                        entries.len()
                    ),
                }),
            };
        }

        self.next_seq = next_seq;
        self.staged_hash = last_hash;
        let seqs: Vec<u64> = entries.iter().map(|entry| entry.seq).collect();
        let mut sync_position = None;
        let append = match appended {
            Ok(Some(positions)) => {
                sync_position = positions.last().copied();
                self.staged_positions
                    .extend(seqs.iter().copied().zip(positions.iter().copied()));
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(e) => Err(e),
        };
        self.staged.extend(entries);
        StagedBatch {
            seqs,
            sync_position,
            sink: sync_position.and(self.wal_sink.clone()),
            append,
        }
    }

    /// Publish every staged entry with `seq <= through_seq`, in seq order.
    ///
    /// The caller must call this only after the sync for `through_seq` returned.
    pub fn publish_through(&mut self, through_seq: u64) {
        let export = self
            .export_sink
            .as_ref()
            .is_some_and(|sink| sink.is_active());
        while self
            .staged
            .front()
            .is_some_and(|entry| entry.seq <= through_seq)
        {
            let Some(entry) = self.staged.pop_front() else {
                break;
            };
            // Route auth events to the separate auth_events stream.
            if entry.event.is_auth_event() {
                if self.auth_events.len() >= 10_000 {
                    self.auth_events.pop_front();
                }
                self.auth_events.push_back(entry.clone());
            }
            if export {
                self.export_pending.push(entry.clone());
            }
            self.published_seq = entry.seq;
            self.published_hash = hash_entry(&entry);
            self.total_entries += 1;
            let position = self.take_staged_position(entry.seq);
            match position {
                Some(position) if self.is_full() => self.extend_wal_only(entry.seq, position),
                // An entry with no position is in memory only, so it stays in the buffer.
                // The buffer overshoots by at most the entries staged before it filled up.
                Some(position) => {
                    self.wal_positions.push_back((entry.seq, position));
                    self.entries.push_back(entry);
                }
                None => self.entries.push_back(entry),
            }
        }
        if self.entries.len() >= self.flush_bound || self.wal_only.is_some() {
            self.flush_control.request_flush();
        }
    }

    /// Remove and return the staged WAL position of the entry at `seq`, if the WAL took it.
    fn take_staged_position(&mut self, seq: u64) -> Option<u64> {
        while let Some(&(staged_seq, position)) = self.staged_positions.front() {
            if staged_seq > seq {
                return None;
            }
            self.staged_positions.pop_front();
            if staged_seq == seq {
                return Some(position);
            }
        }
        None
    }

    /// Add the entry at `seq` to the WAL-only range.
    fn extend_wal_only(&mut self, seq: u64, position: u64) {
        let first_seq = self.wal_only.map_or(seq, |range| range.first_seq);
        self.wal_only = Some(WalOnlyRange {
            first_seq,
            through_seq: seq,
            position,
        });
    }

    /// Test support: record every input in order with one WAL sync, while the caller keeps the audit lock.
    ///
    /// Production code uses [`record_batch_concurrent`], so concurrent recorders share the sync.
    /// Returns the seq of each entry, in input order.
    #[cfg(test)]
    pub fn record_batch_durable<'a>(
        &mut self,
        inputs: impl IntoIterator<Item = AuditRecordInput<'a>>,
    ) -> crate::Result<Vec<u64>> {
        let staged = self.stage_batch(inputs);
        let last = staged.last_seq();
        let (seqs, durable) = staged.wait_durable();
        if let Some(last) = last {
            self.publish_through(last);
        }
        durable.map(|()| seqs)
    }
}

/// Record every input in order, with the sync wait outside the audit lock.
///
/// Concurrent callers share one fsync. Each entry is durable before this returns `Ok`.
/// Returns the seq of each entry, in input order.
pub fn record_batch_concurrent<'a>(
    audit: &Mutex<AuditLog>,
    inputs: impl IntoIterator<Item = AuditRecordInput<'a>>,
) -> crate::Result<Vec<u64>> {
    hand_off_worker(|| {
        let staged = lock_audit_log(audit).stage_batch(inputs);
        let last = staged.last_seq();
        let (seqs, durable) = staged.wait_durable();
        if let Some(last) = last {
            lock_audit_log(audit).publish_through(last);
        }
        durable.map(|()| seqs)
    })
}

/// Record one entry with [`record_batch_concurrent`], best-effort.
///
/// A WAL error is logged and reported, and the entry stays published. Returns its seq.
pub fn record_concurrent(audit: &Mutex<AuditLog>, input: AuditRecordInput<'_>) -> u64 {
    record_batch_best_effort(audit, [input])
}

/// Record every input in order with one sync, best-effort.
///
/// A WAL error is logged and reported, and the entries stay published.
/// Returns the last seq, `0` for an empty batch.
pub fn record_batch_best_effort<'a>(
    audit: &Mutex<AuditLog>,
    inputs: impl IntoIterator<Item = AuditRecordInput<'a>>,
) -> u64 {
    hand_off_worker(|| {
        let staged = lock_audit_log(audit).stage_batch(inputs);
        let seq = staged.last_seq().unwrap_or(0);
        let (_, durable) = staged.wait_durable();
        lock_audit_log(audit).publish_through(seq);
        if let Err(e) = durable {
            tracing::error!(error = %e, seq, "audit WAL write failed, entry is not crash-safe");
            crate::diag::audit_wal_append_failed(&e, seq);
        }
        seq
    })
}

#[cfg(test)]
#[path = "log_commit_tests.rs"]
mod tests;
