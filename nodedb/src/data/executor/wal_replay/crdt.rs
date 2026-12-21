// SPDX-License-Identifier: BUSL-1.1

//! CRDT WAL replay: rebuilds authoritative Loro and sparse document state after crash.

use super::crdt_admission::{replayed_admission, signed_record_metadata};
use crate::data::executor::core_loop::CoreLoop;

impl CoreLoop {
    /// Try to replay one WAL CRDT delta record.
    ///
    /// This single-record entrypoint lets the startup coordinator preserve the
    /// global LSN order across CRDT delta and intent record classes. The bulk
    /// replayer is the implementation, so both entrypoints share one decode,
    /// tombstone, fence, and projection path.
    pub(in crate::data::executor) fn try_replay_crdt_delta(
        &mut self,
        record: &nodedb_wal::WalRecord,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        use nodedb_wal::record::RecordType;

        if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::CrdtDelta) {
            return None;
        }
        self.replay_crdt_wal(std::slice::from_ref(record), num_cores, tombstones);
        Some(1)
    }

    /// Replay WAL CRDT delta records to rebuild CRDT state after crash.
    ///
    /// A document delta rebuilds both the authoritative Loro row and its sparse
    /// document projection under the surrogate the record carries. A snapshot
    /// import carries no row identity and rebuilds Loro state only. A payload
    /// that decodes to neither is refused as unapplied. CRDT records use
    /// `RecordType::CrdtDelta`; the payload is a
    /// `CrdtDeltaWalPayload` as written by `append_crdt_delta` for both
    /// `CrdtOp::Apply` and `CrdtOp::ImportSnapshot`. Loro `import` is
    /// idempotent and commutative, so there is no LSN gate: re-importing a
    /// delta already folded into a loaded checkpoint is a safe no-op.
    ///
    /// Collection lifecycle tombstones are external to Loro and must suppress
    /// older deltas so a hard-purged collection cannot be resurrected.
    pub fn replay_crdt_wal(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let crs = self.crs_context();
        use nodedb_wal::record::RecordType;
        use tracing::{debug, warn};

        let mut replayed = 0usize;

        for record in records {
            if self.replay_halted() {
                break;
            }
            if RecordType::from_raw(record.logical_record_type()) != Some(RecordType::CrdtDelta) {
                continue;
            }

            // Route to the correct core by vShard.
            let vshard_id = record.header.vshard_id as usize;
            let target_core = if num_cores > 0 {
                vshard_id % num_cores
            } else {
                0
            };
            if target_core != self.core_id {
                continue;
            }

            let tid = crate::types::TenantId::new(record.header.tenant_id);

            // Single self-describing decode. The delta is routed to its
            // per-collection LoroDoc by `payload.collection`.
            let payload = match crate::wal::CrdtDeltaWalPayload::decode(&record.payload) {
                Ok(payload) => payload,
                Err(error) => {
                    self.replay_record_unapplied(
                        "crdt",
                        "delta_decode",
                        record.header.lsn,
                        &error.to_string(),
                    );
                    continue;
                }
            };
            let collection = payload.collection.as_str();
            if tombstones.is_tombstoned(
                record.header.database_id,
                tid.as_u64(),
                collection,
                record.header.lsn,
            ) {
                continue;
            }

            let database_id = crate::types::DatabaseId::new(record.header.database_id);
            // The live apply never reads this metadata, so it applied the
            // delta. A record its writer cannot produce halts replay: skipping
            // it drops a committed delta.
            if let Err(error) = signed_record_metadata(&payload, record.header.lsn) {
                self.replay_record_unapplied(
                    "crdt",
                    "signing_metadata",
                    record.header.lsn,
                    &error.to_string(),
                );
                continue;
            }
            if let Some(expected) = payload.expected_frontier_digest {
                let actual = self
                    .crdt_engines
                    .get(&(database_id, tid))
                    .map(|engine| engine.frontier_digest(database_id, collection))
                    .unwrap_or_else(|| {
                        nodedb_crdt::state::frontier_digest::domain_frontier_digest(
                            tid.as_u64(),
                            database_id.as_u64(),
                            collection,
                            None,
                        )
                    });
                if actual != expected {
                    // Replay rebuilds the collection in LSN order, so the
                    // frontier here is the one the live apply fenced against.
                    // The live apply refused the delta, applied nothing, and
                    // held the stream's mark so the sender's re-push is
                    // admitted. Replay skips it and holds the mark the same way.
                    debug!(
                        core = self.core_id,
                        tenant = tid.as_u64(),
                        %collection,
                        lsn = record.header.lsn,
                        "replay skips a CRDT delta its live apply refused at the frontier fence"
                    );
                    continue;
                }
            }

            // Opening the engine restores the tenant's stored dead-letter
            // entries. A record one of them names was rejected by its live
            // apply, which stored the entry and changed no state, so it
            // replays as that rejection. Applying it again would enqueue a
            // second entry, which a queue full of restored entries refuses.
            let already_rejected = match self.get_crdt_engine(database_id, tid) {
                Ok(engine) => engine.dead_letter_recorded(record.header.lsn),
                Err(error) => {
                    self.replay_record_unapplied(
                        "crdt",
                        "engine_open",
                        record.header.lsn,
                        &error.to_string(),
                    );
                    continue;
                }
            };

            let projection = match &payload.target {
                _ if already_rejected => None,
                crate::wal::CrdtDeltaTarget::Document {
                    document_id,
                    surrogate,
                } if payload.interval_only => {
                    match self.replay_interval_only_row(
                        &payload,
                        record.header.lsn,
                        database_id,
                        tid,
                        document_id,
                    ) {
                        Some(merged) => Some((document_id.as_str(), *surrogate, merged)),
                        None => continue,
                    }
                }
                crate::wal::CrdtDeltaTarget::Document {
                    document_id,
                    surrogate,
                } => {
                    let surrogate = *surrogate;
                    let applied = match self.get_crdt_engine(database_id, tid) {
                        Ok(engine) => engine.apply_committed_delta_authenticated(
                            collection,
                            &payload.bytes,
                            crate::engine::crdt::tenant_state::ApplyTarget::Document {
                                document_id,
                                surrogate,
                            },
                            payload.peer_id,
                            replayed_admission(&payload),
                            &crs,
                        ),
                        Err(error) => {
                            self.replay_record_unapplied(
                                "crdt",
                                "engine_open",
                                record.header.lsn,
                                &error.to_string(),
                            );
                            continue;
                        }
                    };
                    match applied {
                        // A delta the restored state already holds imports
                        // nothing. Its row projected when it first applied,
                        // so projecting it again appends a duplicate version.
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Clean {
                            imported_ops: 0,
                            ..
                        } => None,
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Clean {
                            write_set,
                            ..
                        } => {
                            // The engine refuses a delta writing any row but
                            // its target before it installs, so a clean apply
                            // wrote the target alone. A wider write set is an
                            // engine invariant broken after Loro installed the
                            // delta: skipping its projection drops rows.
                            if let Err(error) =
                                Self::single_document_write_set(collection, document_id, &write_set)
                            {
                                self.replay_record_unapplied(
                                    "crdt",
                                    "one_document_contract",
                                    record.header.lsn,
                                    &error.to_string(),
                                );
                                continue;
                            }
                            let Some(engine) = self.crdt_engines.get(&(database_id, tid)) else {
                                self.replay_record_unapplied(
                                    "crdt",
                                    "engine_missing",
                                    record.header.lsn,
                                    "the engine that applied the delta is gone before its row \
                                     projected",
                                );
                                continue;
                            };
                            // A projected row that does not decode is a fault
                            // the replay records, never a skipped projection.
                            match Self::encode_merged_row(engine, collection, document_id) {
                                Ok(merged) => Some((document_id.as_str(), surrogate, merged)),
                                Err(error) => {
                                    self.replay_record_unapplied(
                                        "crdt",
                                        "row_decode",
                                        record.header.lsn,
                                        &error.to_string(),
                                    );
                                    continue;
                                }
                            }
                        }
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Rejected(
                            reason,
                        ) => {
                            // The detached candidate was rejected and discarded.
                            // The committed record remains a deterministic no-op
                            // every replica notes as applied.
                            warn!(core = self.core_id, tenant = tid.as_u64(), %collection, %reason, "CRDT WAL delta rejected during replay");
                            if !self.store_replayed_dead_letter(database_id, tid, record.header.lsn) {
                                continue;
                            }
                            None
                        }
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::DeadLetterRefused {
                            violation,
                            error,
                        } => {
                            // Rejected, and the queue refused its entry, so
                            // nothing but this record holds the delta. Replay
                            // stops at the record: no checkpoint covers it, and
                            // boot refuses until the queue takes the entry.
                            self.replay_record_unapplied(
                                "crdt",
                                "dead_letter_refused",
                                record.header.lsn,
                                &format!(
                                    "delta for {collection} violates {violation}, and the \
                                     dead-letter queue refused it: {error}"
                                ),
                            );
                            continue;
                        }
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Malformed => {
                            // The bytes, their rows, or a missing required
                            // signature decide this, the same at replay as live.
                            // The live apply refused the delta, applied nothing,
                            // and advanced a sender's mark past it. Replay skips
                            // it and advances the mark the same way.
                            if let Some(provenance) = payload.provenance.as_ref() {
                                self.sync_commit(provenance);
                            }
                            debug!(core = self.core_id, tenant = tid.as_u64(), %collection, lsn = record.header.lsn, "replay skips a CRDT delta its live apply refused as malformed");
                            continue;
                        }
                        // The live apply refused the delta on the same rows and
                        // advanced the sender's mark past it, as for malformed
                        // bytes. Replay skips it the same way.
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::UndecodableValue { error } => {
                            if let Some(provenance) = payload.provenance.as_ref() {
                                self.sync_commit(provenance);
                            }
                            debug!(core = self.core_id, tenant = tid.as_u64(), %collection, lsn = record.header.lsn, %error, "replay skips a CRDT delta its live apply refused for an undecodable value");
                            continue;
                        }
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::PendingDependencies => {
                            // Replay rebuilds the collection in LSN order, so
                            // the predecessors are absent here exactly when they
                            // were absent live. The live apply applied nothing
                            // and held the sender's mark for the re-push.
                            // Replay skips the delta and holds the mark the
                            // same way.
                            debug!(
                                core = self.core_id,
                                tenant = tid.as_u64(),
                                %collection,
                                %document_id,
                                lsn = record.header.lsn,
                                "replay skips a CRDT delta its live apply held for missing \
                                 predecessors"
                            );
                            continue;
                        }
                        crate::engine::crdt::tenant_state::ValidatedApplyOutcome::CandidateUnavailable { error } => {
                            // This node failed, not the delta: skipping it
                            // drops a delta the live apply may have applied.
                            self.replay_record_unapplied(
                                "crdt",
                                "candidate_unavailable",
                                record.header.lsn,
                                &format!("no apply candidate for {collection}: {error}"),
                            );
                            continue;
                        }
                    }
                }
                crate::wal::CrdtDeltaTarget::Collection => {
                    // A per-collection snapshot import binds no row identity.
                    // It rebuilds Loro state only; each row's projection comes
                    // from the document records that carry its surrogate.
                    match self.get_crdt_engine(database_id, tid) {
                        Ok(engine) => match engine.apply_committed_delta_authenticated(
                            collection,
                            &payload.bytes,
                            crate::engine::crdt::tenant_state::ApplyTarget::Collection,
                            payload.peer_id,
                            replayed_admission(&payload),
                            &crs,
                        ) {
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Clean {
                                ..
                            } => None,
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Rejected(
                                reason,
                            ) => {
                                warn!(core = self.core_id, tenant = tid.as_u64(), %collection, %reason, "CRDT WAL snapshot import rejected during replay");
                                if !self.store_replayed_dead_letter(database_id, tid, record.header.lsn) {
                                    continue;
                                }
                                None
                            }
                            // See the document arm: nothing but this record
                            // holds the delta, so replay stops at it.
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::DeadLetterRefused {
                                violation,
                                error,
                            } => {
                                self.replay_record_unapplied(
                                    "crdt",
                                    "dead_letter_refused",
                                    record.header.lsn,
                                    &format!(
                                        "snapshot import for {collection} violates {violation}, \
                                         and the dead-letter queue refused it: {error}"
                                    ),
                                );
                                continue;
                            }
                            // See the document arm: the live import refused
                            // the snapshot on the same state, so replay skips it.
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::Malformed => {
                                debug!(core = self.core_id, tenant = tid.as_u64(), %collection, lsn = record.header.lsn, "replay skips a CRDT snapshot import its live apply refused as malformed");
                                continue;
                            }
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::UndecodableValue { error } => {
                                debug!(core = self.core_id, tenant = tid.as_u64(), %collection, lsn = record.header.lsn, %error, "replay skips a CRDT snapshot import its live apply refused for an undecodable value");
                                continue;
                            }
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::PendingDependencies => {
                                debug!(core = self.core_id, tenant = tid.as_u64(), %collection, lsn = record.header.lsn, "replay skips a CRDT snapshot import its live apply refused for missing predecessors");
                                continue;
                            }
                            crate::engine::crdt::tenant_state::ValidatedApplyOutcome::CandidateUnavailable { error } => {
                                self.replay_record_unapplied(
                                    "crdt",
                                    "candidate_unavailable",
                                    record.header.lsn,
                                    &format!("no apply candidate for {collection}: {error}"),
                                );
                                continue;
                            }
                        },
                        Err(error) => {
                            self.replay_record_unapplied(
                                "crdt",
                                "engine_open",
                                record.header.lsn,
                                &error.to_string(),
                            );
                            continue;
                        }
                    }
                }
            };

            // The projection runs under the record's ordinal, so it rewrites
            // the version key its live apply wrote.
            if let Some((document_id, surrogate, merged)) = projection
                && !self.replay_crdt_projection(
                    record,
                    &payload,
                    database_id,
                    tid,
                    super::crdt_project::ReplayedRow {
                        document_id,
                        surrogate,
                        merged,
                    },
                )
            {
                continue;
            }
            if let Some(provenance) = payload.provenance.as_ref() {
                self.sync_commit(provenance);
            }
            // Every successfully imported payload changed authoritative Loro
            // state, including a snapshot import that projects no row. Note it
            // either way.
            self.note_replay_write(
                record.header.database_id,
                tid.as_u64(),
                collection,
                None,
                record.header.lsn,
            );
            replayed += 1;
        }

        // Replay is the longest run of deltas the engine ever sees, and each
        // apply validates into a copy of its collection. Holding that copy
        // across the run is what keeps recovery linear in the number of
        // deltas instead of quadratic; it has no reason to outlive the run.
        self.release_crdt_apply_candidates();

        if replayed > 0 {
            tracing::info!(core = self.core_id, replayed, "WAL CRDT replay complete");
        }
    }
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod crdt_replay_tests;
