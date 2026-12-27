// SPDX-License-Identifier: BUSL-1.1

//! Batch document-row delete for CRDT collections (`CrdtOp::DocDeleteMany`).
//!
//! Each bound target deletes its sparse projection with the full index
//! cascade first and then tombstones its row in Loro. A Loro failure reverses
//! that target's committed sparse delete so storage and Loro stay in step.
//! Once any row of the batch has landed, a later error fail-stops the core and
//! emits a partial-apply refusal so recovery replays the WAL record.

use nodedb_physical::physical_plan::{CrdtDeleteTarget, ReturningSpec};
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::handlers::partial_refusal::refusal_after_rows;
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo,
};
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::handlers::unbound_surrogate::refuse_unbound;
use crate::data::executor::handlers::{returning_doc, returning_rows};
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};

/// Borrowed arguments for [`CoreLoop::execute_crdt_doc_delete_many`].
pub(in crate::data::executor) struct CrdtDocDeleteMany<'a> {
    pub collection: &'a str,
    pub targets: &'a [CrdtDeleteTarget],
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
}

impl CoreLoop {
    /// Delete a batch of CRDT document rows: validate every bound target and
    /// open the CRDT engine before mutating, then delete each bound row from
    /// the sparse store and Loro, emit CDC delete events, and project
    /// `RETURNING`.
    pub(in crate::data::executor) fn execute_crdt_doc_delete_many(
        &mut self,
        task: &ExecutionTask,
        args: CrdtDocDeleteMany<'_>,
    ) -> Response {
        let CrdtDocDeleteMany {
            collection,
            targets,
            returning,
            rls_filters,
        } = args;
        debug!(
            core = self.core_id,
            %collection,
            targets = targets.len(),
            "crdt doc delete many"
        );

        for target in targets {
            if let Some(surrogate) = target.surrogate
                && let Some(refusal) = refuse_unbound("crdt", collection, surrogate)
            {
                return self.response_error(task, refusal);
            }
        }

        let tenant_id = task.request.tenant_id;
        // Open the engine before mutating storage so a missing/corrupt tenant
        // engine refuses cleanly with nothing changed.
        if let Err(e) = self.get_crdt_engine(task.request.database_id, tenant_id) {
            return self.response_error(task, e);
        }

        let database_id = task.request.database_id.as_u64();
        let tid = tenant_id.as_u64();
        let strict_schema = returning
            .is_some()
            .then(|| self.resolve_strict_schema(database_id, tid, collection))
            .flatten();
        let identity_col = returning
            .map(|_| self.identity_column(database_id, tid, collection))
            .unwrap_or_default();

        let mut landed = 0usize;
        let mut removed = 0usize;
        let mut docs: Vec<Value> = Vec::new();
        // A RETURNING decode error answers after the batch, never mid-way.
        let mut decode_error = None;

        for target in targets {
            let Some(surrogate) = target.surrogate else {
                continue;
            };
            let storage_key = StorageKey::for_surrogate(surrogate);
            let outcome = match self.delete_projected_row(
                task,
                tid,
                collection,
                &target.document_id,
                surrogate,
            ) {
                Ok(outcome) => outcome,
                Err(e) => return self.crdt_delete_many_stopped(task, collection, landed, e),
            };
            let row = DocumentRow {
                collection,
                storage_key,
            };
            let tombstone = self
                .get_crdt_engine(task.request.database_id, tenant_id)
                .and_then(|engine| engine.doc_delete(collection, &target.document_id));
            if let Err(e) = tombstone {
                let mut undo = Vec::new();
                push_delete_undo(&mut undo, row, outcome);
                let reversed = self.undo_memory_effects(database_id, tid, undo);
                return self.crdt_delete_many_stopped(
                    task,
                    collection,
                    landed,
                    abort_error(e, reversed),
                );
            }

            let prior_value = outcome.prior_value.clone();
            if self.recording_redo_undo() {
                let mut undo = Vec::new();
                push_delete_undo(&mut undo, row, outcome);
                self.record_redo_undo(undo);
            }
            landed += 1;

            if let Some(prior_bytes) = prior_value.as_deref() {
                removed += 1;
                let identity = RowIdentity::from_user_key(&target.document_id);
                self.emit_document_delete_event(
                    task,
                    tid,
                    collection,
                    identity.clone(),
                    Some(prior_bytes),
                );
                if returning.is_some() {
                    match returning_doc::from_stored(
                        prior_bytes,
                        &identity,
                        strict_schema.as_ref(),
                        &identity_col,
                    ) {
                        Ok(doc) => docs.push(doc),
                        Err(e) => {
                            decode_error.get_or_insert(e);
                        }
                    }
                }
            }
        }

        if removed > 0 {
            self.checkpoint_coordinator.mark_dirty("crdt", removed);
        }
        if let Some(e) = decode_error {
            let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
            return self.response_error(task, code);
        }

        if let Some(spec) = returning {
            match returning_rows::build_rows_payload(spec, rls_filters, &docs, &self.crs_context())
            {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => {
                    let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
                    self.response_error(task, code)
                }
            }
        } else {
            self.response_affected(task, removed as u64)
        }
    }

    fn crdt_delete_many_stopped(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        landed: usize,
        e: crate::Error,
    ) -> Response {
        if landed > 0 {
            self.fail_stop_core(
                FailStopCause::PostInstallFailed,
                &format!(
                    "batch DELETE on CRDT collection '{collection}' removed {landed} rows, then \
                     stopped: {e}"
                ),
            );
        }
        let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
        self.response_error(task, code)
    }
}

#[cfg(test)]
#[path = "crdt_doc_delete_many_tests.rs"]
mod tests;
