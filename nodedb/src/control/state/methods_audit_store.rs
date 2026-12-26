// SPDX-License-Identifier: BUSL-1.1

//! Audit buffer flush, retention pruning, and merged reads for `SharedState`.
//!
//! The in-memory buffer and the catalog together hold the whole audit log.
//! A flush commits buffered entries to the catalog and only then evicts them.
//! Readers copy the buffer first and read the catalog after.
//! So a reader sees every entry recorded before it started.
//!
//! An entry recorded while the buffer is full lives only in the audit WAL.
//! A flush commits those entries from the WAL, and until then a reader reads them there.

use std::collections::BTreeMap;
use std::ops::ControlFlow;

use tracing::{debug, info, warn};

use super::SharedState;
use crate::control::security::audit::guard::{AuditLogGuard, lock_audit_log};
use crate::control::security::audit::log::WalOnlyRange;
use crate::control::security::audit::{
    AuditEntry, AuditEvent, ChainReport, ChainVerifier, checkpoint_detail,
};
use crate::control::security::catalog::audit::AuditPrunePlan;

/// Microseconds in one day, for the age-based retention cutoff.
const MICROS_PER_DAY: u64 = 86_400 * 1_000_000;

/// Feeds a verifier in ascending seq order, with each seq once, through the tail seq.
///
/// A seq can sit in two sources while a flush moves it, and a WAL scan can repeat one.
struct ChainFeed<'a> {
    verifier: ChainVerifier<'a>,
    last_fed: u64,
    last_seq: u64,
}

impl ChainFeed<'_> {
    fn push(&mut self, entry: &AuditEntry) {
        if entry.seq > self.last_fed && entry.seq <= self.last_seq {
            self.verifier.push(entry);
            self.last_fed = entry.seq;
        }
    }
}

/// Merge persisted and buffered entries by seq and keep the newest `limit`.
///
/// A seq present in both sources appears once. The result is in ascending seq order.
fn merge_newest(
    persisted: Vec<AuditEntry>,
    buffered: Vec<AuditEntry>,
    limit: usize,
) -> Vec<AuditEntry> {
    let mut by_seq: BTreeMap<u64, AuditEntry> = persisted.into_iter().map(|e| (e.seq, e)).collect();
    by_seq.extend(buffered.into_iter().map(|e| (e.seq, e)));
    let skip = by_seq.len().saturating_sub(limit);
    by_seq.into_values().skip(skip).collect()
}

impl SharedState {
    fn lock_audit(&self) -> AuditLogGuard<'_> {
        lock_audit_log(&self.audit)
    }

    /// Visit the entries of `range` from the audit WAL, one at a time, in ascending seq order.
    ///
    /// A record outside `range` is never kept. A malformed record is skipped with a warning,
    /// and its `(data_lsn, bytes)` go into `malformed` when the caller passes one.
    /// The visitor can see an entry twice, when a truncation restarts the scan.
    fn visit_wal_only(
        &self,
        range: WalOnlyRange,
        mut malformed: Option<&mut Vec<(u64, Vec<u8>)>>,
        mut visit: impl FnMut(AuditEntry) -> crate::Result<()>,
    ) -> crate::Result<()> {
        self.wal.scan_audit_entries(|data_lsn, bytes| {
            match zerompk::from_msgpack::<AuditEntry>(bytes) {
                Ok(entry) if entry.seq > range.through_seq => return Ok(ControlFlow::Break(())),
                Ok(entry) if entry.seq >= range.first_seq => visit(entry)?,
                Ok(_) => {}
                Err(e) => {
                    warn!(error = %e, data_lsn, "skipping malformed audit WAL record");
                    if let Some(found) = malformed.as_deref_mut()
                        && !found.iter().any(|(lsn, b)| *lsn == data_lsn && b == bytes)
                    {
                        found.push((data_lsn, bytes.to_vec()));
                    }
                }
            }
            Ok(ControlFlow::Continue(()))
        })
    }

    /// The newest `limit` entries that live only in the audit WAL now and pass `filter`.
    ///
    /// The scan holds at most `limit` entries, plus the one it is reading.
    fn wal_only_entries(
        &self,
        limit: usize,
        filter: impl Fn(&AuditEntry) -> bool,
    ) -> crate::Result<Vec<AuditEntry>> {
        let Some(range) = self.lock_audit().wal_only() else {
            return Ok(Vec::new());
        };
        let mut newest: BTreeMap<u64, AuditEntry> = BTreeMap::new();
        self.visit_wal_only(range, None, |entry| {
            if filter(&entry) {
                newest.insert(entry.seq, entry);
                if newest.len() > limit {
                    newest.pop_first();
                }
            }
            Ok(())
        })?;
        Ok(newest.into_values().collect())
    }

    /// Newest `limit` audit entries that pass `filter`, in ascending seq order.
    ///
    /// The result holds every entry recorded before this call started.
    pub fn recent_audit_entries(
        &self,
        limit: usize,
        filter: impl Fn(&AuditEntry) -> bool,
    ) -> crate::Result<Vec<AuditEntry>> {
        let mut buffered: Vec<AuditEntry> = self
            .lock_audit()
            .all()
            .iter()
            .rev()
            .filter(|entry| filter(entry))
            .take(limit)
            .cloned()
            .collect();
        buffered.extend(self.wal_only_entries(limit, &filter)?);
        let persisted = self
            .credentials
            .catalog()
            .load_recent_audit_entries(limit, &filter)?;
        Ok(merge_newest(persisted, buffered, limit))
    }

    /// DML audit entries whose event LSN lies above its core's floor, in ascending seq order.
    ///
    /// `floors[c]` is core `c`'s floor. A core at or past `floors.len()` has floor 0.
    /// The buffer is copied first and the catalog index is read after, as in [`Self::recent_audit_entries`].
    pub fn dml_audits_above(&self, floors: &[u64]) -> crate::Result<Vec<AuditEntry>> {
        let above = |entry: &AuditEntry| {
            entry.event == AuditEvent::DmlAudit
                && crate::event::sink_ledger::audit::dml_event_position(&entry.detail).is_some_and(
                    |(core, lsn)| lsn > floors.get(core as usize).copied().unwrap_or(0),
                )
        };
        let mut buffered: Vec<AuditEntry> = self
            .lock_audit()
            .all()
            .iter()
            .filter(|entry| above(entry))
            .cloned()
            .collect();
        buffered.extend(self.wal_only_entries(usize::MAX, above)?);
        let persisted = self.credentials.catalog().load_dml_audits_above(floors)?;
        Ok(merge_newest(persisted, buffered, usize::MAX))
    }

    /// Verify the hash chain and report on the seqs in `from_seq..=to_seq`.
    ///
    /// Returns the report and the highest seq the log holds in that range.
    /// The scan holds one catalog or WAL entry at a time, plus a copy of the bounded buffer.
    /// It ends at the seq the tail hash belongs to, so a later record changes nothing.
    /// The flush gate covers the buffer snapshot and the opening of the catalog view,
    /// so no flush or prune moves entries between the two.
    /// The catalog scan runs without the gate, so a long log never holds up a flush.
    /// Only a WAL-only range keeps the gate, because a flush truncates the WAL it reads.
    pub fn verify_audit_chain(
        &self,
        from_seq: u64,
        to_seq: u64,
    ) -> crate::Result<(ChainReport, Option<u64>)> {
        crate::control::security::audit::log_commit::hand_off_worker(|| {
            let control = self.lock_audit().flush_control();
            let gate = control.serialize();
            let (buffered, wal_only, last_seq, tail_hash) = {
                let log = self.lock_audit();
                (
                    log.all().iter().cloned().collect::<Vec<_>>(),
                    log.wal_only(),
                    log.last_seq(),
                    log.last_hash().to_string(),
                )
            };

            let persisted = self.credentials.catalog().begin_audit_scan()?;
            let _gate = wal_only.is_some().then_some(gate);

            crate::fail_point!("audit::verify::after_snapshot");

            let mut feed = ChainFeed {
                verifier: ChainVerifier::new(from_seq, to_seq, &tail_hash),
                last_fed: 0,
                last_seq,
            };
            persisted.visit(last_seq, |entry| {
                feed.push(&entry);
                Ok(())
            })?;
            let mut buffered = buffered.iter().peekable();
            if let Some(range) = wal_only {
                self.visit_wal_only(range, None, |entry| {
                    // The two sources interleave by seq.
                    while let Some(earlier) = buffered.next_if(|e| e.seq <= entry.seq) {
                        feed.push(earlier);
                    }
                    feed.push(&entry);
                    Ok(())
                })?;
            }
            for entry in buffered {
                feed.push(entry);
            }
            let last_in_range = feed.verifier.last_in_range();
            Ok((feed.verifier.finish(), last_in_range))
        })
    }

    /// Flush buffered audit entries to the catalog, then apply retention pruning.
    ///
    /// Entries stay in the buffer until the catalog commit succeeds.
    /// On a catalog error they stay buffered for the next flush.
    /// Flushes are serialized, so two callers never interleave.
    /// The flush executor and explicit maintenance calls run this. A recorder never does.
    /// A flush that committed wakes every recorder waiting for backpressure.
    /// A flush that failed wakes none, so those recorders wait out their time bound.
    /// Returns whether the buffer reached the catalog.
    pub fn flush_audit_log(&self) -> bool {
        let control = self.lock_audit().flush_control();
        let committed = {
            let _serialized = control.serialize();
            let committed = self.persist_audit_buffer();
            if committed {
                self.prune_audit_catalog();
            }
            committed
        };
        if committed {
            control.note_flush_completed();
        }
        committed
    }

    /// Commit `entries` to the catalog.
    fn commit_audit_entries(&self, entries: &[AuditEntry]) -> crate::Result<()> {
        #[cfg(test)]
        if self.lock_audit().flush_control().catalog_fault_injected() {
            return Err(crate::Error::Internal {
                detail: "injected audit catalog error".into(),
            });
        }
        self.credentials.catalog().append_audit_entries(entries)
    }

    /// Commit the buffer and the WAL-only entries to the catalog, and evict what was committed.
    ///
    /// Returns `false` when a catalog commit failed.
    fn persist_audit_buffer(&self) -> bool {
        let (entries, wal_only) = {
            let log = self.lock_audit();
            (log.snapshot_for_persistence(), log.wal_only())
        };
        let mut committed_position = None;
        if let Some(through_seq) = entries.last().map(|e| e.seq) {
            if let Err(e) = self.commit_audit_entries(&entries) {
                warn!(
                    error = %e,
                    count = entries.len(),
                    "failed to persist audit entries, kept for the next flush"
                );
                crate::diag::audit_flush_not_persisted(&e, entries.len(), through_seq);
                return false;
            }
            committed_position = self.lock_audit().evict_persisted(through_seq);
            debug!(count = entries.len(), "flushed audit entries to catalog");
        }
        if let Some(range) = wal_only {
            if !self.commit_wal_only(range) {
                return false;
            }
            committed_position = committed_position.max(Some(range.position));
        }
        // The catalog holds every entry through `committed_position`, so the WAL drops them.
        // A truncation error leaves the records in place, and the next flush covers them.
        let wal_sink = self.lock_audit().wal_sink();
        if let (Some(position), Some(sink)) = (committed_position, wal_sink)
            && let Err(e) = sink.truncate_through(position)
        {
            warn!(error = %e, position, "failed to truncate the audit WAL");
            crate::diag::audit_wal_not_truncated(&e, position);
        }
        true
    }

    /// Commit the entries of `range` from the audit WAL to the catalog, in bounded batches.
    ///
    /// Returns `false` when a read or a commit failed. The range stays for the next flush.
    fn commit_wal_only(&self, range: WalOnlyRange) -> bool {
        let chunk_len = crate::control::security::audit::DEFAULT_FLUSH_BOUND;
        let mut chunk = Vec::with_capacity(chunk_len);
        let mut committed = 0usize;
        let mut malformed = Vec::new();
        let scanned = self.visit_wal_only(range, Some(&mut malformed), |entry| {
            chunk.push(entry);
            if chunk.len() >= chunk_len {
                self.commit_audit_entries(&chunk)?;
                committed += chunk.len();
                chunk.clear();
            }
            Ok(())
        });
        let last_chunk = scanned
            .and_then(|()| self.commit_audit_entries(&chunk))
            .and_then(|()| self.quarantine_audit_records(&malformed));
        if let Err(e) = last_chunk {
            warn!(
                error = %e,
                committed,
                "failed to persist WAL-only audit entries, kept for the next flush"
            );
            crate::diag::audit_flush_not_persisted(&e, committed, range.through_seq);
            return false;
        }
        debug!(
            count = committed + chunk.len(),
            "flushed WAL-only audit entries to catalog"
        );
        self.lock_audit().note_wal_only_committed(range);
        true
    }

    /// Record each undecodable audit WAL record as a row whose detail holds its bytes.
    ///
    /// The row reaches the audit WAL before the truncation that drops the record.
    /// A row that is not durable returns an error, so the flush keeps the record.
    fn quarantine_audit_records(&self, records: &[(u64, Vec<u8>)]) -> crate::Result<()> {
        for (data_lsn, bytes) in records {
            let detail =
                crate::control::security::audit::restore::quarantine_detail(*data_lsn, bytes);
            // The record stays in the WAL until a later flush truncates past it,
            // so a flush can meet it again.
            let quarantined = self.recent_audit_entries(1, |entry| {
                entry.event == AuditEvent::AuditRecordQuarantined && entry.detail == detail
            })?;
            if !quarantined.is_empty() {
                continue;
            }
            let (durable, seq, _) = self.audit_record_buffered(
                AuditEvent::AuditRecordQuarantined,
                None,
                None,
                "audit_flush",
                &detail,
            );
            if let Err(e) = durable {
                crate::diag::audit_wal_append_failed(&e, seq);
                return Err(e);
            }
        }
        Ok(())
    }

    /// Apply the age and count retention limits to the persisted audit log.
    fn prune_audit_catalog(&self) {
        if self.audit_retention_days > 0 {
            self.prune_audit_by_age(self.audit_retention_days);
        }
        if self.audit_max_entries > 0 {
            self.prune_audit_by_count(self.audit_max_entries);
        }
    }

    /// Prune persisted entries older than `retention_days`.
    fn prune_audit_by_age(&self, retention_days: u32) {
        let retention_us = u64::from(retention_days).saturating_mul(MICROS_PER_DAY);
        let now_us = crate::control::security::audit::entry::now_us();
        let cutoff = now_us.saturating_sub(retention_us);
        let plan = self.credentials.catalog().plan_audit_prune_before(cutoff);
        self.apply_audit_prune("retention_age", plan);
    }

    /// Prune the oldest persisted entries until at most `max_entries` remain.
    fn prune_audit_by_count(&self, max_entries: u64) {
        let plan = self
            .credentials
            .catalog()
            .plan_audit_prune_to_count(max_entries);
        self.apply_audit_prune("retention_count", plan);
    }

    /// Record the prune's checkpoint, persist it, then delete the planned rows.
    ///
    /// The checkpoint names the hash the first surviving entry links to.
    /// It reaches the catalog before any row is deleted.
    /// So a crash cannot leave a surviving head that the chain verifier cannot anchor.
    fn apply_audit_prune(&self, source: &'static str, plan: crate::Result<Option<AuditPrunePlan>>) {
        let plan = match plan {
            Ok(Some(plan)) => plan,
            Ok(None) => return,
            Err(e) => {
                warn!(error = %e, source, "failed to plan audit pruning");
                crate::diag::audit_prune_not_applied(&e, source);
                return;
            }
        };
        let detail = checkpoint_detail(
            plan.pruned_count,
            plan.through_seq.saturating_add(1),
            &plan.anchor_hash,
        );
        let (durable, seq, _) =
            self.audit_record_buffered(AuditEvent::AuditCheckpoint, None, None, source, &detail);
        if let Err(e) = durable {
            warn!(error = %e, source, "audit checkpoint WAL write failed");
            crate::diag::audit_wal_append_failed(&e, seq);
        }
        if !self.persist_audit_buffer() {
            return;
        }
        match self
            .credentials
            .catalog()
            .delete_audit_through(plan.through_seq)
        {
            Ok(pruned) => info!(
                pruned,
                through_seq = plan.through_seq,
                source,
                "pruned audit entries"
            ),
            Err(e) => {
                warn!(error = %e, source, "failed to prune audit entries");
                crate::diag::audit_prune_not_applied(&e, source);
            }
        }
    }
}

#[cfg(test)]
#[path = "methods_audit_store_tests.rs"]
mod tests;
