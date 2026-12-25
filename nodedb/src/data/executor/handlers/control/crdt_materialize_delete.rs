// SPDX-License-Identifier: BUSL-1.1

//! Projection of a CRDT row delete into the sparse document store.
//!
//! A delta that deletes its target row projects through
//! `apply_point_delete`, the helper SQL DELETE on a CRDT collection uses.
//! The tombstone version, its index tombstones, the cascades and the delete
//! event match that path.

use tracing::warn;

use nodedb_types::{RowIdentity, Surrogate};

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::chain_guard::{AbandonedWrite, abandon_write};
use crate::data::executor::handlers::point::apply_delete::{PointDeleteOutcome, PointDeleteParams};
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo,
};
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::StorageKey;
use crate::types::TenantId;

impl CoreLoop {
    /// Close the stored row an import deleted, with the side effects a SQL
    /// DELETE on the collection produces. A row the projection never held
    /// projects nothing: no version, no cascade, no event.
    ///
    /// The tombstone version is stored history, so the tenant's charge takes
    /// it. The delete event carries the task's `CrdtSync` source, as the
    /// synced put event does.
    pub(super) fn materialize_synced_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        document_id: &str,
        surrogate: Surrogate,
    ) -> crate::Result<()> {
        let storage_key = StorageKey::for_surrogate(surrogate);
        if self
            .sparse
            .get(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &storage_key,
            )?
            .is_none()
        {
            return Ok(());
        }
        let outcome = self.delete_projected_row(task, tid, collection, document_id, surrogate)?;
        if let Err(e) = self.recharge_document_history(task.request.database_id, TenantId::new(tid))
        {
            crate::diag::history_charge_stale(&e, "crdt materialize delete");
            warn!(
                core = self.core_id,
                %collection,
                error = %e,
                "document history recharge after a crdt delete failed; the prior charge stays"
            );
        }
        if let Some(prior) = outcome.prior_value.as_deref() {
            self.emit_document_delete_event(
                task,
                tid,
                collection,
                RowIdentity::from_user_key(document_id),
                Some(prior),
            );
        }
        if self.recording_redo_undo() {
            let mut undo = Vec::new();
            push_delete_undo(
                &mut undo,
                DocumentRow {
                    collection,
                    storage_key,
                },
                outcome,
            );
            self.record_redo_undo(undo);
        }
        Ok(())
    }

    /// Delete the projected row `surrogate` names from the sparse store in
    /// one committed write transaction. The tombstone version, its index
    /// tombstones and every cascade come from `apply_point_delete`.
    ///
    /// Enforcement does not run: the write was admitted on its origin. SQL
    /// DELETE and the synced delete both remove rows through here.
    ///
    /// A failure leaves no partial write and no in-memory change. Events,
    /// RETURNING and the undo log stay with the caller.
    pub(super) fn delete_projected_row(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        document_id: &str,
        surrogate: Surrogate,
    ) -> crate::Result<PointDeleteOutcome> {
        let database_id = task.request.database_id.as_u64();
        let storage_key = StorageKey::for_surrogate(surrogate);
        // The removal and its index cascades share this txn. An `Err` drops
        // it uncommitted, so none of them land.
        let txn = self.sparse.begin_write()?;
        let outcome = self.apply_point_delete(
            &txn,
            PointDeleteParams {
                database_id,
                tid,
                collection,
                document_id,
                surrogate,
                user_roles: &task.request.user_roles,
                enforce: false,
                resolved_targets: &[],
            },
        )?;
        if let Err(e) = self.commit_or_stop(txn, "crdt_materialize::delete_commit") {
            // The dropped txn reverses the durable writes only. The
            // in-memory cascades are reversed here.
            return Err(abandon_write(
                self,
                AbandonedWrite::row(database_id, tid, collection, &storage_key)
                    .undo(outcome.memory_undo),
                crate::Error::DataPlane(ErrorCode::Internal {
                    detail: format!("commit: {e}"),
                }),
            ));
        }
        self.checkpoint_coordinator.mark_dirty("sparse", 1);
        Ok(outcome)
    }
}
