// SPDX-License-Identifier: BUSL-1.1

//! WAL replay arm for the Document engine.
//!
//! Installed-document records carry exact stored bytes, canonical fields,
//! version bounds, schema witnesses, and chain heads. Their replay bypasses
//! defaults, generated expressions, and chain derivation. Submitted transaction
//! origins retain their existing execution path until their outcomes migrate.
//!
//! This arm applies document records in LSN order: the standalone records of
//! autocommit writes, and the sub-records of committed `TransactionRedo`
//! records and of `WriteGroup` records alike. A point write's pre-dispatch
//! record carries the row its plan names. The parts of a write's
//! `WriteGroup`, journalled from the write's `Response::write_set`, carry
//! every row the apply decided. A restart replays the tail above the durable
//! floor, and a point-in-time restore replays every archived record above
//! its base, so both rebuild exactly the rows the WAL names.
//!
//! A delete tombstones no edge here. The edges of its node carry their own
//! records, which the graph arm writes at the ordinal the live write
//! stamped.
//!
//! ## Record payload shape
//!
//! Submitted origins use these tuple encodings (`wal_dispatch::document`):
//!
//! * PUT — `(collection, document_id, value, Option<SyncProvenance>, surrogate)`.
//!   The trailing `surrogate` is the stable identity `apply_point_put` keys on,
//!   and `value` is the MessagePack body `apply_point_put` encodes into storage.
//!   A stamped put carries an 8-tuple that appends `(sys_from,
//!   valid_from_ms, valid_until_ms)`. `crate::wal::DocumentPutRedo` decodes
//!   both forms, and a decoded stamp forces the put onto the versioned store
//!   at that exact version key. A clone copy appends a trailing `true` to
//!   the stamped tuple, and installs only where its row holds no version.
//! * DELETE — `(collection, document_id, Option<SyncProvenance>, surrogate)`.
//!   The redb storage key is `StorageKey::for_surrogate(surrogate)`, and the
//!   delete cascade keys on it. A stamped delete appends its `sys_from` as a
//!   fifth element. `crate::wal::DocumentDeleteRedo` decodes both forms, and
//!   the decoded stamp forces the versioned tombstone at that exact version
//!   key.
//!
//! Every document collection keeps versions, so every row a write stores
//! reaches the WAL stamped: a point write journals its stamped image after
//! apply (`Response::write_set`), a transaction's redo carries the stamp its
//! resolve pinned, and every other producer stamps the rows it writes. A
//! record without a stamp is a point write's pre-dispatch record. The apply
//! decided that row's version key, and the stamped image carries the row, or
//! the apply wrote nothing (a delete of an absent row). Restart replay skips
//! every unstamped record, so each row lands once, at the key the live write
//! used. A committed-redo install refuses an unstamped record: no producer
//! writes one into a redo, and installing it would stamp a key no replay
//! reproduces.
//!
//! ## Idempotency
//!
//! Every document write lands as a version. A stamped op writes its exact
//! version key, so replaying it again rewrites the same version. A point
//! write journals its stamped image and cancels its unstamped pre-dispatch
//! record. Replaying a suffix of records that already applied re-applies
//! each post-image in the order the core applied them, and converges on the
//! state the last one left, so no checkpoint gate is needed. No replay
//! stamps a version of its own, so no replay adds a version a live write did
//! not write. A secondary vector index is gated by
//! the vector checkpoint's stamp inside `apply_point_put`, so a vector node the
//! restored index holds is never inserted twice. A PUT to a hash-chained
//! collection stores the submitted body with the row's link, which replay
//! reuses from the durable row or derives from the durable head (see
//! `wal_replay_redo_document_apply`).
//! Applied through the same shared core write path the transaction batch uses
//! (`apply_point_put` / `apply_point_delete`), never a reimplementation.
//!
//! ## Write-path enforcement is deliberately NOT run on redo
//!
//! Replay calls `apply_point_put` / `apply_point_delete` directly, one level
//! BELOW the enforcement funnel, so no materialized-sum delta is folded here —
//! and that is the correct behaviour, not an omission. A delta is a RELATIVE
//! change to a target row's stored total, so re-applying one over a target row
//! that is already durable double-counts it. A write's fold rows are durable
//! once its stored write set is, and the parts of its group journal them, so
//! replay installs the target rows from the parts. Folding again on replay
//! would add the same amount a second time.
//!
//! The exception is a committed record whose install never became durable:
//! boot found no stored write set and no part for it. Its folds were
//! reverted with it, so replay folds its writes once (see
//! `handlers::transaction::redo_apply::replay_fold`).
//!
//! ### Why Raft replication does the opposite
//!
//! Replication re-EXECUTES rather than re-APPLIES, and the two answers follow
//! from that difference alone — not from a policy about who may fold.
//!
//! A redo record is a POST-IMAGE: the row as it ended up, plus a sibling redo
//! record for the target row as IT ended up. Replaying both restores the pair
//! exactly, and a delta folded on top would be a third, uncounted contribution.
//!
//! A replicated record is the SOURCE row only — no post-image of the target
//! exists on the wire, and no node but the proposer ever computed one. A replica
//! that skipped enforcement would install the source row and leave its own copy
//! of the target's balance untouched, serving a total short by every row it ever
//! replicated while looking perfectly healthy. So it must fold, which is why the
//! replicated record carries the resolution the fold needs (see
//! `control::wal_replication::decode::document`).
//!
//! Both paths run exactly once over their own node's state; they differ only in
//! whether that state already contains the effect.
//!
//! ### Committed-redo apply
//!
//! A replica applying a committed `TransactionRedo` Raft entry drives this arm
//! with a redo-apply scope open. The source rows it writes then fold into
//! their targets and link their hash chain, exactly as replication does (see
//! `handlers::transaction::redo_apply`). With no scope open this arm is
//! restart replay, which folds only a never-durable record.

use nodedb_types::Surrogate;
use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;

use super::core_loop::CoreLoop;
use super::handlers::transaction::overlay::BitemporalStamp;
use super::handlers::transaction::redo_apply::CommittedDocWrite;
use super::wal_replay_redo_document_apply::{ReplayDocDelete, ReplayDocPut};
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::wal::redo::op_index::RedoOpIndex;
use crate::wal::{DocumentDeleteRedo, DocumentPutRedo};

impl CoreLoop {
    /// Replay every document `Put` / `Delete` record in `records`, standalone
    /// and reconstituted alike, in slice order.
    ///
    /// Only records whose payload decodes as a document tuple are applied; KV
    /// (leading `"kv_*"` discriminator) and graph (map-encoded edge payload)
    /// `Put`/`Delete` records fail the strict decode and are skipped for the
    /// KV / graph arms to handle.
    ///
    /// `ops` names each record's index among its redo record's ops. Restart
    /// replay folds a never-durable record's op only above its fold ledger.
    pub(crate) fn replay_document_redo(
        &mut self,
        records: &[WalRecord],
        ops: &RedoOpIndex,
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let mut puts = 0usize;
        let mut deletes = 0usize;

        for (position, record) in records.iter().enumerate() {
            let op = ops.of(position);
            // A never-durable record's writes fold, as its install did.
            self.step_replay_fold(record, num_cores);
            if self.replay_halted() {
                break;
            }
            let record_type = RecordType::from_raw(record.logical_record_type());
            let is_put = record_type == Some(RecordType::Put);
            let is_delete = record_type == Some(RecordType::Delete);
            if self.replay_document_index_step(record, record_type, num_cores, tombstones)
                || (!is_put && !is_delete)
            {
                continue;
            }

            let vshard = crate::types::VShardId::new(record.header.vshard_id);
            if crate::types::core_for_vshard(vshard, num_cores) != self.core_id {
                continue;
            }

            let tenant_id = record.header.tenant_id;
            let database_id = record.header.database_id;
            let record_lsn = record.header.lsn;

            if is_put {
                let installed = match crate::wal::redo::installed_document::InstalledDocumentRedo::<
                    nodedb_physical::physical_plan::StorageMode,
                >::decode(&record.payload)
                {
                    Ok(installed) => installed,
                    Err(error) => {
                        self.replay_record_unapplied(
                            "document",
                            "installed_decode",
                            record_lsn,
                            &error.to_string(),
                        );
                        continue;
                    }
                };
                if let Some(installed) = installed {
                    if tombstones.is_tombstoned(
                        database_id,
                        tenant_id,
                        &installed.collection,
                        record_lsn,
                    ) {
                        continue;
                    }
                    if installed.surrogate == Surrogate::ZERO.as_u32() {
                        self.replay_record_unapplied(
                            "document",
                            "installed_identity",
                            record_lsn,
                            "installed document carries no surrogate",
                        );
                        continue;
                    }
                    if self.claim_for_validation() {
                        continue;
                    }
                    let collection = installed.collection.clone();
                    let surrogate = installed.surrogate;
                    match self.replay_installed_document(
                        database_id,
                        tenant_id,
                        record_lsn,
                        installed,
                    ) {
                        Ok(()) => {
                            puts += 1;
                            self.note_replay_write(
                                database_id,
                                tenant_id,
                                &collection,
                                Some(KeyRepr::Surrogate(surrogate)),
                                record_lsn,
                            );
                        }
                        Err(error) => self.replay_record_unapplied(
                            "document",
                            "installed_put",
                            record_lsn,
                            &error.to_string(),
                        ),
                    }
                    continue;
                }
                // A KV value must never be read as a document body.
                if is_kv_put_record(&record.payload) {
                    continue;
                }
                // A decoded stamp places the row on the versioned store at
                // exactly the version key the live write used. Replay keys
                // the row by its surrogate. The record's text `document_id`
                // is the client key, read only by a committed redo apply for
                // the row's event identity.
                let Some(DocumentPutRedo {
                    collection,
                    document_id,
                    value,
                    provenance: _,
                    surrogate: surrogate_u32,
                    stamp,
                    clone_copy,
                }) = DocumentPutRedo::decode(&record.payload)
                else {
                    continue;
                };
                let stamp = stamp.map(|s| BitemporalStamp {
                    sys_from: s.sys_from,
                    valid_from_ms: s.valid_from_ms,
                    valid_until_ms: s.valid_until_ms,
                });
                if tombstones.is_tombstoned(database_id, tenant_id, &collection, record_lsn) {
                    continue;
                }
                // Every document writer binds the row's surrogate before the
                // append. A record without it is refused, never replayed
                // under `ZERO`.
                if surrogate_u32 == Surrogate::ZERO.as_u32() {
                    self.replay_record_unapplied(
                        "document",
                        "put_identity",
                        record_lsn,
                        &format!(
                            "document put of '{document_id}' in '{collection}' carries no surrogate"
                        ),
                    );
                    continue;
                }
                // The stamped image journalled after apply carries the row.
                if stamp.is_none() {
                    self.unstamped_document_record("put", record_lsn, &collection, &document_id);
                    continue;
                }
                if self.claim_for_validation() {
                    continue;
                }
                // A clone copy installs only where its row holds no version:
                // a write into the clone wins over a copy.
                if clone_copy {
                    match self.doc_row_holds_a_version(
                        database_id,
                        tenant_id,
                        &collection,
                        surrogate_u32,
                    ) {
                        Ok(false) => {}
                        Ok(true) => continue,
                        Err(error) => {
                            self.replay_record_unapplied(
                                "document",
                                "clone_copy_probe",
                                record_lsn,
                                &format!(
                                    "clone copy of '{document_id}' in '{collection}' could not \
                                     read its row: {error}"
                                ),
                            );
                            continue;
                        }
                    }
                }
                // Carry the stamp into apply scratch (forcing the versioned
                // branch at the exact stamp the commit-time install used) and
                // fold its ordinal into the shared clock so post-restart writes
                // stamp above it.
                if let Some(s) = stamp {
                    self.observe_bitemporal_ordinal(s.sys_from);
                    self.apply_scope.bitemporal_stamps.insert(surrogate_u32, s);
                }
                let folds = self.redo_folds_op(record_lsn, op);
                // The body derives under the pins the record's install used.
                let applied = self.under_replay_pins(record_lsn, false, |core| {
                    if folds {
                        core.apply_committed_document_put(
                            CommittedDocWrite {
                                database_id,
                                tenant_id,
                                collection: &collection,
                                document_id: &document_id,
                                surrogate: surrogate_u32,
                                record_lsn,
                                op,
                                clone_copy,
                            },
                            &value,
                        )
                    } else {
                        core.apply_document_put(
                            ReplayDocPut {
                                database_id,
                                tenant_id,
                                collection: &collection,
                                surrogate: surrogate_u32,
                                record_lsn,
                            },
                            &value,
                        )
                    }
                });
                if stamp.is_some() {
                    self.apply_scope.bitemporal_stamps.remove(&surrogate_u32);
                }
                if applied {
                    puts += 1;
                    self.note_replay_write(
                        database_id,
                        tenant_id,
                        &collection,
                        Some(KeyRepr::Surrogate(surrogate_u32)),
                        record_lsn,
                    );
                }
            } else {
                // Replay keys the row by its surrogate. The record's text
                // `document_id` is the client key. The graph cascade keys
                // nodes by it, and a committed redo apply names the row's
                // event by it.
                // A stamped delete carries its tombstone's system time. The
                // stamp forces the versioned tombstone at that exact version
                // key.
                let Some(DocumentDeleteRedo {
                    collection,
                    document_id,
                    provenance: _,
                    surrogate: surrogate_u32,
                    sys_from,
                }) = DocumentDeleteRedo::decode(&record.payload)
                else {
                    continue;
                };
                if tombstones.is_tombstoned(database_id, tenant_id, &collection, record_lsn) {
                    continue;
                }
                // A delete record names a bound row. One under `ZERO` is
                // refused, never replayed.
                if surrogate_u32 == Surrogate::ZERO.as_u32() {
                    self.replay_record_unapplied(
                        "document",
                        "delete_identity",
                        record_lsn,
                        &format!(
                            "document delete of '{document_id}' in '{collection}' carries no \
                             surrogate"
                        ),
                    );
                    continue;
                }
                // The stamped image journalled after apply carries the
                // removal, or the delete removed nothing.
                if sys_from.is_none() {
                    self.unstamped_document_record("delete", record_lsn, &collection, &document_id);
                    continue;
                }
                if self.claim_for_validation() {
                    continue;
                }
                if let Some(sys) = sys_from {
                    self.observe_bitemporal_ordinal(sys);
                    self.apply_scope.bitemporal_stamps.insert(
                        surrogate_u32,
                        BitemporalStamp {
                            sys_from: sys,
                            valid_from_ms: i64::MIN,
                            valid_until_ms: i64::MAX,
                        },
                    );
                }
                let folds = self.redo_folds_op(record_lsn, op);
                let removed = if folds {
                    self.apply_committed_document_delete(CommittedDocWrite {
                        database_id,
                        tenant_id,
                        collection: &collection,
                        document_id: &document_id,
                        surrogate: surrogate_u32,
                        record_lsn,
                        op,
                        clone_copy: false,
                    })
                } else {
                    self.apply_document_delete(ReplayDocDelete {
                        database_id,
                        tenant_id,
                        collection: &collection,
                        document_id: &document_id,
                        surrogate: surrogate_u32,
                        record_lsn,
                    })
                };
                if sys_from.is_some() {
                    self.apply_scope.bitemporal_stamps.remove(&surrogate_u32);
                }
                if removed {
                    deletes += 1;
                    self.note_replay_write(
                        database_id,
                        tenant_id,
                        &collection,
                        Some(KeyRepr::Surrogate(surrogate_u32)),
                        record_lsn,
                    );
                }
            }
        }
        self.end_replay_fold();

        if puts > 0 || deletes > 0 {
            tracing::info!(
                core = self.core_id,
                puts,
                deletes,
                "WAL document redo replay complete"
            );
        }
    }
}

/// True when `payload` is a KV put or KV batch-put record: both share
/// `RecordType::Put` with document writes but lead with a discriminator no
/// document record carries.
fn is_kv_put_record(payload: &[u8]) -> bool {
    let discriminator = |disc: &str| disc == "kv_put" || disc == "kv_batch_put";
    // The payload decodes as a whole `kv_put` tuple, else as a whole
    // `kv_batch_put` tuple (current per-entry or legacy scalar shape). It is a
    // KV record when the decoded tuple's discriminator names that shape. A
    // document record decodes as neither.
    match zerompk::from_msgpack::<crate::data::executor::wal_replay::kv_put::KvPutTuple>(payload) {
        Ok((disc, ..)) => discriminator(&disc),
        Err(_) => {
            matches!(
                zerompk::from_msgpack::<crate::data::executor::wal_replay::kv_put::KvBatchPutTuple>(
                    payload
                ),
                Ok((disc, ..)) if discriminator(&disc)
            ) || matches!(
                zerompk::from_msgpack::<
                    crate::data::executor::wal_replay::kv_put::KvBatchPutLegacyTuple,
                >(payload),
                Ok((disc, ..)) if discriminator(&disc)
            )
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_redo_document_tests.rs"]
mod tests;
