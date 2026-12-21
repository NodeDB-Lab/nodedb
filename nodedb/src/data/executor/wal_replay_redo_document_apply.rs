// SPDX-License-Identifier: BUSL-1.1

//! Restart-replay writes of one submitted document redo sub-record.
//!
//! Each op runs through the shared core write path (`apply_point_put` /
//! `apply_point_delete`) in its own redb write transaction, with
//! `enforce = false` and no materialized-sum fold (see
//! `wal_replay_redo_document`).
//!
//! ## Hash-chained collections
//!
//! A submitted redo put carries the submitted body. The chain link derives
//! at install from the head the install sees, so it is in no WAL record. Replay
//! therefore marks the row through [`ChainGuard::chain_redo_put`]: a row
//! already installed is stored again with its durable bytes and the head
//! stays, and a row the crash kept from installing links from the durable
//! head. The head advances in the row's own transaction. Re-applying a record
//! never links it twice.

use nodedb_types::Surrogate;

use super::core_loop::CoreLoop;
use super::enforcement::chain_guard::{
    AbandonedWrite, ChainGuard, abandon_write, abort_after_apply,
};
use super::handlers::point::apply_delete::PointDeleteParams;
use super::handlers::point::apply_put::PointPutParams;
use super::row_image_limit::RowImageRefusal;
use crate::engine::document::store::StorageKey;

/// One document row a restart-replay delete removes.
pub(super) struct ReplayDocDelete<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    /// The row's client key. The deleted-node tracker keys nodes by it.
    pub document_id: &'a str,
    pub surrogate: u32,
    pub record_lsn: u64,
}

/// Why a replayed document write did not apply.
enum ReplayWriteError {
    /// The row's image check refused it.
    Refused(RowImageRefusal),
    /// Any other error.
    Failed(crate::Error),
}

/// One document row a restart-replay put writes.
pub(super) struct ReplayDocPut<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub surrogate: u32,
    pub record_lsn: u64,
}

impl CoreLoop {
    /// Apply one document PUT through `apply_point_put` in its own redb write
    /// transaction. `enforce = false`: replayed writes were admission-checked
    /// when first committed. Returns whether the write was applied and
    /// committed.
    ///
    /// A put that fails halts replay, with one exception. A row the image
    /// check refuses is rejected and skipped: over the row image limit, or
    /// with a map key that is not a string. Every replica refuses it alike,
    /// so the record changed no state anywhere.
    pub(super) fn apply_document_put(&mut self, row: ReplayDocPut<'_>, value: &[u8]) -> bool {
        let collection = row.collection;
        let surrogate = Surrogate::new(row.surrogate);
        let storage_key = StorageKey::for_surrogate(surrogate);

        let mut chain = ChainGuard::begin(self, row.database_id, row.tenant_id, collection);
        if let Err(e) = self.mark_replayed_put(&mut chain, &row, &storage_key, value) {
            self.replay_write_failed(
                row.record_lsn,
                "put_chain_link",
                ReplayWriteError::Failed(e),
            );
            return false;
        }

        let txn = match self.sparse.begin_write() {
            Ok(t) => t,
            Err(e) => {
                chain.restore(self);
                self.replay_write_failed(
                    row.record_lsn,
                    "put_begin_write",
                    ReplayWriteError::Failed(e),
                );
                return false;
            }
        };
        // The row's in-memory index entries, kept so a failed settle or
        // commit can reverse them.
        let mut memory_undo = Vec::new();
        // A replayed put installs a logged record: it never evaluates a
        // volatile DEFAULT.
        let previous_journaled = std::mem::replace(&mut self.apply_scope.journaled, true);
        let prepared = self.prepare_point_put(
            &txn,
            PointPutParams {
                database_id: row.database_id,
                tid: row.tenant_id,
                collection,
                storage_key,
                surrogate,
                value,
                index_text: true,
                user_roles: &[],
                enforce: false,
                // Replay reinstalls committed history: its commit judged
                // UNIQUE on each record's post-state.
                unique: crate::data::executor::enforcement::unique::UniqueJudge::Unit,
                resolved_targets: &[],
                wal_lsn: (row.record_lsn != 0).then(|| crate::types::Lsn::new(row.record_lsn)),
                // A redo carries the submitted body: the guards inject
                // again, and the commit already judged them.
                guards: crate::data::executor::enforcement::typeguard::GuardScope::InjectOnly,
                // The redo's stamp carries the interval and overrides this.
                valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
            },
        );
        // The image check runs here as well as in the apply, so its typed
        // refusal reaches the replay policy.
        let refused = prepared.as_ref().ok().and_then(|prepared| {
            self.check_installed_image_size(
                row.database_id,
                row.tenant_id,
                collection,
                storage_key,
                prepared.installed(),
            )
            .err()
        });
        if let Some(refusal) = refused {
            self.apply_scope.journaled = previous_journaled;
            let e = abort_after_apply(
                self,
                &mut chain,
                AbandonedWrite::row(row.database_id, row.tenant_id, collection, &storage_key),
                crate::Error::from(refusal.clone()),
            );
            self.fail_stop_on_failed_undo(&e);
            self.replay_write_failed(row.record_lsn, "put", ReplayWriteError::Refused(refusal));
            return false;
        }
        let applied = prepared
            .and_then(|prepared| self.apply_prepared_point_put(&txn, prepared))
            .and_then(|mut outcome| {
                memory_undo = std::mem::take(&mut outcome.memory_undo);
                chain.settle(self, surrogate, &outcome.installed.stored)
            })
            .and_then(|()| chain.persist_head(self, &txn));
        self.apply_scope.journaled = previous_journaled;
        // An error drops the write txn un-committed, which rolls it back.
        let committed = applied.and_then(|()| {
            txn.commit().map_err(|e| crate::Error::Storage {
                engine: "sparse".into(),
                detail: format!("WAL document redo commit: {e}"),
            })
        });
        match committed {
            Ok(()) => {
                self.checkpoint_coordinator.mark_dirty("sparse", 1);
                true
            }
            Err(e) => {
                let e = abort_after_apply(
                    self,
                    &mut chain,
                    AbandonedWrite::row(row.database_id, row.tenant_id, collection, &storage_key)
                        .undo(memory_undo),
                    e,
                );
                self.fail_stop_on_failed_undo(&e);
                self.replay_write_failed(row.record_lsn, "put", ReplayWriteError::Failed(e));
                false
            }
        }
    }

    /// Settle a replayed write that did not apply at `stage`. A row the
    /// image check refused is rejected and skipped. Every other error halts
    /// replay.
    fn replay_write_failed(&mut self, record_lsn: u64, stage: &str, error: ReplayWriteError) {
        match error {
            ReplayWriteError::Refused(refusal) => {
                let code = refusal.code().clone();
                let detail = format!("document {stage} row refused by its image check: {code:?}");
                self.replay_record_rejected("document", record_lsn, Some(Box::new(code)), &detail);
            }
            ReplayWriteError::Failed(error) => {
                self.replay_record_unapplied("document", stage, record_lsn, &error.to_string());
            }
        }
    }

    /// Mark a replayed put on a hash-chained collection. A no-op when the
    /// collection declares no chain.
    fn mark_replayed_put(
        &mut self,
        chain: &mut ChainGuard,
        row: &ReplayDocPut<'_>,
        storage_key: &StorageKey,
        value: &[u8],
    ) -> crate::Result<()> {
        if !chain.enabled() {
            return Ok(());
        }
        let prior =
            self.current_row(row.database_id, row.tenant_id, row.collection, storage_key)?;
        // Restart replay applies committed records, whose origin already
        // judged any carried link.
        chain.chain_redo_put(
            self,
            Surrogate::new(row.surrogate),
            value,
            prior.as_deref(),
            true,
        )
    }

    /// Fail-stop the core when `error` reports a failed undo. An in-memory
    /// entry that did not reverse leaves the core's state unknown, so the
    /// core stops serving.
    fn fail_stop_on_failed_undo(&mut self, error: &crate::Error) {
        if let crate::Error::DataPlane(code) = error {
            self.fail_stop_on_rollback_code(code);
        }
    }

    /// Apply one document DELETE through `apply_point_delete` in its own redb
    /// write transaction. `enforce = false` for the same reason as the put
    /// path. The row's node keeps its edges: the WAL names every tombstone
    /// the delete's transaction stamped. Returns whether a row was removed.
    /// A delete that fails halts replay.
    pub(super) fn apply_document_delete(&mut self, row: ReplayDocDelete<'_>) -> bool {
        let ReplayDocDelete {
            database_id,
            tenant_id,
            collection,
            document_id,
            surrogate: surrogate_u32,
            record_lsn,
        } = row;
        let surrogate = Surrogate::new(surrogate_u32);
        let txn = match self.sparse.begin_write() {
            Ok(t) => t,
            Err(e) => {
                self.replay_write_failed(
                    record_lsn,
                    "delete_begin_write",
                    ReplayWriteError::Failed(e),
                );
                return false;
            }
        };
        match self.apply_point_delete(
            &txn,
            PointDeleteParams {
                database_id,
                tid: tenant_id,
                collection,
                document_id,
                surrogate,
                user_roles: &[],
                enforce: false,
                resolved_targets: &[],
            },
        ) {
            Ok(outcome) => match txn.commit() {
                Ok(()) => {
                    self.checkpoint_coordinator.mark_dirty("sparse", 1);
                    outcome.prior_value.is_some()
                }
                Err(e) => {
                    // The dropped txn reverses the durable writes only. The
                    // in-memory cascades are reversed here.
                    let storage_key = StorageKey::for_surrogate(surrogate);
                    let e = abandon_write(
                        self,
                        AbandonedWrite::row(database_id, tenant_id, collection, &storage_key)
                            .undo(outcome.memory_undo),
                        crate::Error::Storage {
                            engine: "sparse".into(),
                            detail: format!("WAL document redo commit: {e}"),
                        },
                    );
                    self.fail_stop_on_failed_undo(&e);
                    self.replay_write_failed(
                        record_lsn,
                        "delete_commit",
                        ReplayWriteError::Failed(e),
                    );
                    false
                }
            },
            Err(e) => {
                // The write txn is dropped un-committed (rolled back) on the
                // early return.
                self.replay_write_failed(record_lsn, "delete", ReplayWriteError::Failed(e));
                false
            }
        }
    }

    /// Settle an unstamped document `kind` record (`put` or `delete`).
    /// Restart replay skips it: it is a point write's pre-dispatch record,
    /// whose stamped image carries the row. A committed-redo install refuses
    /// it: no producer writes an unstamped row into a redo.
    pub(super) fn unstamped_document_record(
        &mut self,
        kind: &str,
        record_lsn: u64,
        collection: &str,
        document_id: &str,
    ) {
        if self.applying_committed_redo() {
            self.replay_record_unapplied(
                "document",
                "unstamped_version",
                record_lsn,
                &format!(
                    "document {kind} of '{document_id}' in '{collection}' carries no version \
                     stamp"
                ),
            );
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_redo_document_apply_tests.rs"]
mod tests;
