// SPDX-License-Identifier: BUSL-1.1

//! Document writes of a committed redo record while its apply scope is open.
//!
//! The document redo arm hands each decoded row here instead of its restart
//! path. A replica applying a committed record re-executes the write the way
//! the transaction batch did: it links the hash chain on an insert (a row
//! already installed keeps its durable link) and folds the row into its
//! materialized-sum targets inside the row's own write transaction.
//!
//! Restart replay runs this path for one kind of record only: a committed
//! record whose install never became durable (see `replay_fold`). It folds
//! with the sum targets the record's WAL copy carries. Every other record
//! replays on the plain path and folds nothing: the parts of its group carry
//! its fold rows.
//!
//! Constraint checks ran before the first write (see `validate`), so the
//! writes run with `enforce = false`. In the install pass every written row
//! records the undo entries that reverse it and the target rows it folded
//! into. Under a batched install the row's transaction also records the
//! fold ledger and the target rows (see `fold_ledger`).

use nodedb_types::Surrogate;
use redb::WriteTransaction;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::redo_image::WriteSetRow;
use crate::data::executor::enforcement::chain_guard::{
    AbandonedWrite, ChainGuard, abandon_write, abort_after_apply,
};
use crate::data::executor::enforcement::write_hook::{self, HookCtx, ImageBody, WriteImages};
use crate::data::executor::handlers::point::apply_delete::PointDeleteParams;
use crate::data::executor::handlers::point::apply_put::PointPutParams;
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo, push_put_undo, push_target_undo,
};
use crate::engine::document::store::{RowIdentity, StorageKey};
use crate::event::WriteOp;
use crate::types::Lsn;

use super::state::AppliedDocWrite;

/// One document row a committed redo record writes.
pub(in crate::data::executor) struct CommittedDocWrite<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    /// The row's client identity text.
    pub document_id: &'a str,
    pub surrogate: u32,
    pub record_lsn: u64,
    /// The row's index among its record's ops. `None` for a row that is no
    /// op of a redo record.
    pub op: Option<u64>,
    /// The write is a clone copy: a source row's version, which changes
    /// nothing a reader of the clone sees, so it emits no event.
    pub clone_copy: bool,
}

impl CoreLoop {
    /// Write one document put of a committed record. Returns whether the row
    /// was written; an error is kept on the open scope for the apply to report.
    pub(in crate::data::executor) fn apply_committed_document_put(
        &mut self,
        row: CommittedDocWrite<'_>,
        value: &[u8],
    ) -> bool {
        let result = self.committed_document_put(&row, value);
        self.settle_committed_write(row.record_lsn, result.map(|()| true))
    }

    /// Remove one document row of a committed record. Returns whether a row
    /// was removed.
    pub(in crate::data::executor) fn apply_committed_document_delete(
        &mut self,
        row: CommittedDocWrite<'_>,
    ) -> bool {
        let result = self.committed_document_delete(&row);
        self.settle_committed_write(row.record_lsn, result)
    }

    /// Keep a failed write's error on the open scope. Restart replay halts:
    /// a fold it skips loses the row's delta for good.
    fn settle_committed_write(&mut self, record_lsn: u64, result: crate::Result<bool>) -> bool {
        match result {
            Ok(applied) => applied,
            Err(error) => {
                match self.redo_apply.scope.as_mut() {
                    Some(scope) => scope.record_error(error),
                    None => self.replay_record_unapplied(
                        "document",
                        "replay_fold",
                        record_lsn,
                        &format!("folding a never-durable record's document write failed: {error}"),
                    ),
                }
                false
            }
        }
    }

    fn committed_document_put(
        &mut self,
        row: &CommittedDocWrite<'_>,
        value: &[u8],
    ) -> crate::Result<()> {
        let resolved = self.committed_sum_targets(row);
        let surrogate = Surrogate::new(row.surrogate);
        let storage_key = StorageKey::for_surrogate(surrogate);
        let wal_lsn = (row.record_lsn != 0).then(|| Lsn::new(row.record_lsn));
        let hook_ctx = HookCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: row.database_id,
            tid: row.tenant_id,
            collection: row.collection,
            resolved_targets: &resolved,
            // A committed record defers a target by omission from `resolved`.
            deferred_sum_targets: &[],
            wal_lsn,
        };

        // The pre-image decides whether the hash chain links the row or reuses its durable link.
        let mut chain = ChainGuard::begin(self, row.database_id, row.tenant_id, row.collection);
        let prior_bytes = if chain.enabled() {
            self.current_row(row.database_id, row.tenant_id, row.collection, &storage_key)?
        } else {
            None
        };
        // A restore's rows carry their source links to relink. A commit's rows
        // never carry one: the validate pass refused it. Restart replay applies
        // records their origin already judged.
        let relink = self.redo_apply.scope.as_ref().is_none_or(|scope| {
            scope.origin == nodedb_physical::physical_plan::RedoOrigin::Restore
        });
        chain.chain_redo_put(self, surrogate, value, prior_bytes.as_deref(), relink)?;

        let txn = match self.sparse.begin_write() {
            Ok(txn) => txn,
            Err(error) => {
                chain.restore(self);
                return Err(error);
            }
        };
        let mut outcome = match self.apply_point_put(
            &txn,
            PointPutParams {
                database_id: row.database_id,
                tid: row.tenant_id,
                collection: row.collection,
                storage_key,
                surrogate,
                value,
                index_text: true,
                user_roles: &[],
                enforce: false,
                unique: crate::data::executor::enforcement::unique::UniqueJudge::Unit,
                resolved_targets: &resolved,
                wal_lsn,
                // A committed transaction's redo: the guards inject again, and
                // the commit already judged them.
                guards: crate::data::executor::enforcement::typeguard::GuardScope::InjectOnly,
                // The redo's stamp carries the interval and overrides this.
                valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
            },
        ) {
            Ok(outcome) => outcome,
            Err(error) => {
                return Err(abort_after_apply(
                    self,
                    &mut chain,
                    abandoned(row, &storage_key),
                    error,
                ));
            }
        };
        if let Err(error) = chain
            .settle(self, surrogate, &outcome.installed.stored)
            .and_then(|()| chain.persist_head(self, &txn))
        {
            return Err(abort_after_apply(
                self,
                &mut chain,
                abandoned(row, &storage_key).undo(std::mem::take(&mut outcome.memory_undo)),
                error,
            ));
        }

        // Derived balances use the actual prior row and the installed postimage.
        let images = match outcome.prior_value.as_deref() {
            Some(old) => WriteImages::Update {
                old: ImageBody::Stored(old),
                new: ImageBody::Stored(&outcome.installed.stored),
            },
            None => WriteImages::Insert {
                new: ImageBody::Stored(&outcome.installed.stored),
            },
        };
        // A version installed below the row's newest version folds nothing:
        // the newer version's write folded from this one's image already.
        let fold = if outcome.history.is_some() {
            Ok(Vec::new())
        } else {
            write_hook::run(self, &txn, &hook_ctx, images).map(|e| e.target_writes)
        };
        let mut target_writes = match fold {
            Ok(target_writes) => target_writes,
            Err(error) => {
                return Err(abort_after_apply(
                    self,
                    &mut chain,
                    abandoned(row, &storage_key).undo(std::mem::take(&mut outcome.memory_undo)),
                    error,
                ));
            }
        };
        let event = match self.prepare_installed_put_event(
            &WriteSetRow {
                database_id: row.database_id,
                tid: row.tenant_id,
                collection: row.collection,
                identity: RowIdentity::from_user_key(row.document_id),
            },
            &outcome.installed,
            outcome.prior_value.as_deref(),
        ) {
            Ok(value) => value,
            Err(error) => {
                return Err(abort_after_apply(
                    self,
                    &mut chain,
                    abandoned(row, &storage_key)
                        .undo(std::mem::take(&mut outcome.memory_undo))
                        .targets(target_writes),
                    error,
                ));
            }
        };
        if let Err(error) = self
            .write_fold_ledger_in_txn(&txn, row, &target_writes)
            .and_then(|()| commit_row(txn))
        {
            return Err(abort_after_apply(
                self,
                &mut chain,
                abandoned(row, &storage_key)
                    .undo(std::mem::take(&mut outcome.memory_undo))
                    .targets(target_writes),
                error,
            ));
        }
        self.checkpoint_coordinator.mark_dirty("sparse", 1);

        self.record_committed_doc_write(AppliedDocWrite {
            collection: row.collection.to_string(),
            identity: RowIdentity::from_user_key(row.document_id),
            op: if outcome.prior_value.is_some() {
                WriteOp::Update
            } else {
                WriteOp::Insert
            },
            old_value: None,
            event: Some(event),
            emits_event: !row.clone_copy,
        });
        if self.recording_redo_undo() {
            let mut undo = Vec::new();
            push_target_undo(&mut undo, &mut target_writes);
            push_put_undo(
                &mut undo,
                DocumentRow {
                    collection: row.collection,
                    storage_key,
                },
                outcome,
                chain.prior(),
            );
            self.record_redo_undo(undo);
        }
        self.record_committed_targets(target_writes);
        Ok(())
    }

    fn committed_document_delete(&mut self, row: &CommittedDocWrite<'_>) -> crate::Result<bool> {
        let resolved = self.committed_sum_targets(row);
        let surrogate = Surrogate::new(row.surrogate);
        let storage_key = StorageKey::for_surrogate(surrogate);
        let hook_ctx = HookCtx {
            target_unique: crate::data::executor::enforcement::unique::UniqueJudge::Row,
            database_id: row.database_id,
            tid: row.tenant_id,
            collection: row.collection,
            resolved_targets: &resolved,
            // A committed record defers a target by omission from `resolved`.
            deferred_sum_targets: &[],
            wal_lsn: (row.record_lsn != 0).then(|| Lsn::new(row.record_lsn)),
        };

        let txn = self.sparse.begin_write()?;
        let mut outcome = self.apply_point_delete(
            &txn,
            PointDeleteParams {
                database_id: row.database_id,
                tid: row.tenant_id,
                collection: row.collection,
                document_id: row.document_id,
                surrogate,
                user_roles: &[],
                enforce: false,
                resolved_targets: &resolved,
            },
        )?;
        // An abort below drops `txn` uncommitted, which reverses the durable
        // writes only. `abandon_write` reverses the in-memory cascades.
        // A history tombstone folds nothing: the newer version's write
        // folded from the closed image already.
        let folds = outcome.history.is_none();
        let mut target_writes = match outcome.prior_value {
            Some(ref old) if folds => match write_hook::run(
                self,
                &txn,
                &hook_ctx,
                WriteImages::Delete {
                    old: ImageBody::Stored(old),
                },
            ) {
                Ok(enforcement) => enforcement.target_writes,
                Err(error) => {
                    let undo = std::mem::take(&mut outcome.memory_undo);
                    return Err(abandon_write(
                        self,
                        abandoned(row, &storage_key).undo(undo),
                        error,
                    ));
                }
            },
            _ => Vec::new(),
        };
        if let Err(error) = self
            .write_fold_ledger_in_txn(&txn, row, &target_writes)
            .and_then(|()| commit_row(txn))
        {
            let undo = std::mem::take(&mut outcome.memory_undo);
            return Err(abandon_write(
                self,
                abandoned(row, &storage_key)
                    .undo(undo)
                    .targets(target_writes),
                error,
            ));
        }
        self.checkpoint_coordinator.mark_dirty("sparse", 1);

        let removed = outcome.prior_value.clone();
        // A delete that removed no row can still have cascaded side effects to
        // reverse, so its undo is recorded either way.
        if self.recording_redo_undo() {
            let mut undo = Vec::new();
            push_target_undo(&mut undo, &mut target_writes);
            push_delete_undo(
                &mut undo,
                DocumentRow {
                    collection: row.collection,
                    storage_key,
                },
                outcome,
            );
            self.record_redo_undo(undo);
        }
        let Some(old_value) = removed else {
            return Ok(false);
        };
        self.record_committed_doc_write(AppliedDocWrite {
            collection: row.collection.to_string(),
            identity: RowIdentity::from_user_key(row.document_id),
            op: WriteOp::Delete,
            old_value: Some(old_value),
            event: None,
            emits_event: true,
        });
        self.record_committed_targets(target_writes);
        Ok(true)
    }

    /// The sum targets `row` folds into: the open committed-redo scope's.
    /// With no scope open, the targets restart replay folds the row's
    /// never-durable record with, looked up by the record's LSN.
    fn committed_sum_targets(
        &self,
        row: &CommittedDocWrite<'_>,
    ) -> Vec<nodedb_physical::physical_plan::ResolvedSumTarget> {
        match self.redo_apply.scope.as_ref() {
            Some(scope) => scope.sum_targets_for(row.collection),
            None => self.replay_fold_targets(row.record_lsn, row.collection),
        }
    }

    fn record_committed_doc_write(&mut self, write: AppliedDocWrite) {
        if let Some(scope) = self.redo_apply.scope.as_mut() {
            scope.hold_doc_write(write);
        }
    }

    /// Keep the target rows a fold wrote: on the open scope, else for the
    /// write set of the record restart replay folds.
    fn record_committed_targets(
        &mut self,
        targets: Vec<crate::data::executor::enforcement::materialized_sum::apply::TargetWrite>,
    ) {
        match self.redo_apply.scope.as_mut() {
            Some(scope) => scope.hold_targets(&targets),
            None => self.record_replay_fold_targets(targets),
        }
    }
}

/// A put of `row` abandoned after `apply_point_put` ran. The caller drops its
/// transaction uncommitted.
fn abandoned<'a>(row: &CommittedDocWrite<'a>, storage_key: &'a StorageKey) -> AbandonedWrite<'a> {
    AbandonedWrite::row(row.database_id, row.tenant_id, row.collection, storage_key)
}

fn commit_row(txn: WriteTransaction) -> crate::Result<()> {
    txn.commit().map_err(|e| crate::Error::Storage {
        engine: "sparse".into(),
        detail: format!("committed redo document commit: {e}"),
    })
}
