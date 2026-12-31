// SPDX-License-Identifier: BUSL-1.1

//! Actual per-request policy and UNIQUE proofs inside shared-IO transactions.

use crate::bridge::dispatch::JournalGroup;
use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::enforcement::unique::{PostImage, UniqueJudge};
use crate::data::executor::handlers::point::apply_put::{PointPutOutcome, PointPutParams};
use crate::data::executor::handlers::transaction::redo_apply::check_task_pinned;
use crate::data::executor::task::ExecutionTask;
use nodedb_physical::physical_plan::{DocumentOp, RedoPins};
use redb::WriteTransaction;

pub(super) struct BatchApplyResult {
    pub outcomes: Vec<Result<PointPutOutcome, Response>>,
    pub apply_failed: bool,
}

impl CoreLoop {
    /// A preparation refusal changes no row; an application error requires whole-IO rollback.
    pub(super) fn apply_batched_puts(
        &mut self,
        txn: &WriteTransaction,
        batch: &[ExecutionTask],
    ) -> BatchApplyResult {
        // Every task of the batch carries one pin set (`same_pin_set`), so the
        // batch derives and judges under one view, opened once. A view that
        // does not open refuses every task, and nothing is stored.
        let pins = batch
            .first()
            .and_then(|task| task.request.config_pins.clone());
        let held = match pins.as_deref().map(|pins| self.begin_pinned_apply(pins)) {
            None => None,
            Some(Ok(held)) => Some(held),
            Some(Err(refusal)) => {
                let code = ErrorCode::from(refusal);
                return BatchApplyResult {
                    outcomes: batch
                        .iter()
                        .map(|task| Err(self.response_error(task, code.clone())))
                        .collect(),
                    apply_failed: false,
                };
            }
        };
        let applied = self.apply_batched_puts_under(txn, batch, pins.as_deref());
        if let Some(held) = held {
            self.restore_judging(held);
        }
        applied
    }

    fn point_put_pressure_refusal(
        &self,
        task: &ExecutionTask,
        db_id: u64,
        tid: u64,
    ) -> Option<Response> {
        if !matches!(
            task.request.admission,
            crate::bridge::envelope::Admission::Admitted
        ) {
            return None;
        }
        let PhysicalPlan::Document(op) = task.plan() else {
            return None;
        };
        for engine in crate::data::executor::dispatch::document_write_engines(self, db_id, tid, op)
        {
            if let Some(refusal) = self.check_engine_pressure(task, engine) {
                return Some(refusal);
            }
        }
        self.index_pressure_refusal(task)
    }

    /// [`Self::apply_batched_puts`] under the open view of `pins`. A task
    /// that leaves a collection it writes unpinned is refused alone and
    /// stores nothing.
    fn apply_batched_puts_under(
        &mut self,
        txn: &WriteTransaction,
        batch: &[ExecutionTask],
        pins: Option<&RedoPins>,
    ) -> BatchApplyResult {
        let mut results: Vec<Result<PointPutOutcome, Response>> = Vec::with_capacity(batch.len());
        let mut apply_failed = false;
        let mut accepted_documents = Vec::with_capacity(batch.len());
        let previous_schemas = std::mem::take(self.apply_scope.storage_schemas.get_mut());
        for (index, task) in batch.iter().enumerate() {
            if let Some(pins) = pins
                && let Err(refusal) = check_task_pinned(task, pins)
            {
                accepted_documents.push(None);
                results.push(Err(self.response_error(task, refusal)));
                continue;
            }
            let PhysicalPlan::Document(DocumentOp::PointPut {
                collection,
                document_id,
                value,
                rls_write_check,
                surrogate,
                resolved_sum_targets,
                valid_time,
                ..
            }) = task.plan()
            else {
                apply_failed = true;
                accepted_documents.push(None);
                results.push(Err(self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: "coalesced write contains a non-PointPut request".into(),
                    },
                )));
                continue;
            };
            let tid = task.request.tenant_id.as_u64();
            let db_id = task.request.database_id.as_u64();
            if let Some(refusal) = self.point_put_pressure_refusal(task, db_id, tid) {
                accepted_documents.push(None);
                results.push(Err(refusal));
                continue;
            }
            let storage_key = crate::engine::document::store::StorageKey::for_surrogate(*surrogate);
            let carried = task.request.system_ordinal;
            if let Some(ordinal) = carried {
                self.observe_bitemporal_ordinal(ordinal);
            }
            let previous_ordinal =
                std::mem::replace(&mut self.apply_scope.replicated_ordinal, carried);
            let prepared = if let Some(error) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "document",
                    collection.as_str(),
                    *surrogate,
                ) {
                Err(crate::Error::DataPlane(error))
            } else {
                self.prepare_point_put(
                    txn,
                    PointPutParams {
                        database_id: db_id,
                        tid,
                        collection: collection.as_str(),
                        storage_key,
                        surrogate: *surrogate,
                        value,
                        index_text: true,
                        user_roles: &task.request.user_roles,
                        enforce: true,
                        unique: UniqueJudge::Unit,
                        wal_lsn: task.wal_lsn(),
                        resolved_targets: resolved_sum_targets.as_slice(),
                        guards: crate::data::executor::enforcement::typeguard::GuardScope::Document,
                        valid_time: *valid_time,
                    },
                )
            };
            let prepared = prepared.and_then(|prepared| {
                let row_identity = crate::engine::document::store::RowIdentity::from_user_key(
                    document_id.as_str(),
                );
                let prepared = prepared.with_identity(&row_identity);
                let identity_column = self.identity_column(db_id, tid, collection.as_str());
                let crs = self.crs_context();
                if crate::data::executor::handlers::rls_write_gate::requires_preimage_check(
                    rls_write_check,
                ) {
                    let prior = self.current_row_body_in_txn(
                        txn,
                        db_id,
                        tid,
                        collection.as_str(),
                        &storage_key,
                    )?;
                    let strict_schema = self.resolve_strict_schema(db_id, tid, collection.as_str());
                    crate::data::executor::handlers::rls_write_gate::admit_optional_stored_row(
                        rls_write_check,
                        prior.as_deref().map(|body| {
                            crate::data::executor::handlers::rls_write_gate::GatedRow {
                                body,
                                identity: &row_identity,
                                strict_schema: strict_schema.as_ref(),
                                identity_column: &identity_column,
                            }
                        }),
                        tid,
                        collection.as_str(),
                        &crs,
                    )?;
                }
                crate::data::executor::handlers::rls_write_gate::admit_installed_row(
                    rls_write_check,
                    prepared.installed(),
                    &row_identity,
                    &identity_column,
                    tid,
                    collection.as_str(),
                    &crs,
                )?;
                let document = self.check_batched_put_unique(
                    &batch[..=index],
                    &accepted_documents,
                    prepared.installed(),
                )?;
                Ok((prepared, document))
            });
            let applied = match prepared {
                Ok((prepared, document)) => match self.apply_prepared_point_put(txn, prepared) {
                    Ok(outcome) => {
                        accepted_documents.push(document);
                        Ok(outcome)
                    }
                    Err(error) => {
                        apply_failed = true;
                        accepted_documents.push(None);
                        Err(error)
                    }
                },
                Err(error) => {
                    accepted_documents.push(None);
                    Err(error)
                }
            };
            self.apply_scope.replicated_ordinal = previous_ordinal;
            // The error keeps its own code: a UNIQUE refusal answers 23505.
            results.push(applied.map_err(|e| self.response_error(task, e)));
        }

        *self.apply_scope.storage_schemas.get_mut() = previous_schemas;
        BatchApplyResult {
            outcomes: results,
            apply_failed,
        }
    }

    /// Judge one request against earlier accepted images and the committed index.
    fn check_batched_put_unique(
        &self,
        tasks: &[ExecutionTask],
        earlier_documents: &[Option<nodedb_types::Value>],
        candidate: &crate::types::SharedInstalledDocument,
    ) -> crate::Result<Option<nodedb_types::Value>> {
        let Some((last, earlier)) = tasks.split_last() else {
            return Ok(None);
        };
        let PhysicalPlan::Document(DocumentOp::PointPut {
            collection,
            surrogate,
            ..
        }) = last.plan()
        else {
            return Ok(None);
        };
        let database_id = last.request.database_id;
        let tenant_id = last.request.tenant_id;
        let Some(config) = self.unique_config(
            database_id.as_u64(),
            tenant_id.as_u64(),
            collection.as_str(),
        ) else {
            return Ok(None);
        };
        let earlier_json: Vec<_> = earlier_documents
            .iter()
            .map(|document| {
                document
                    .as_ref()
                    .map(crate::engine::document::store::stored_json)
            })
            .collect();
        let document = self.decode_stored_value(config, &candidate.stored)?;
        let candidate_json = crate::engine::document::store::stored_json(&document);
        let mut rows = Vec::new();
        for (task, document) in earlier.iter().zip(&earlier_json) {
            let Some(document) = document else {
                continue;
            };
            let PhysicalPlan::Document(DocumentOp::PointPut {
                collection: written,
                surrogate,
                ..
            }) = task.plan()
            else {
                continue;
            };
            if task.request.database_id == database_id
                && task.request.tenant_id == tenant_id
                && written.as_str() == collection.as_str()
            {
                rows.push(PostImage {
                    surrogate: surrogate.as_u32(),
                    doc: Some(document),
                    judged: false,
                });
            }
        }
        rows.push(PostImage {
            surrogate: surrogate.as_u32(),
            doc: Some(&candidate_json),
            judged: true,
        });
        self.check_unit_unique(
            database_id.as_u64(),
            tenant_id.as_u64(),
            collection.as_str(),
            &rows,
        )?;
        Ok(Some(document))
    }

    /// Reverse the in-memory side effects of batched puts whose shared
    /// transaction drops uncommitted: the cache entry each put wrote and the
    /// R-tree, vector and sparse entries of each applied put, last put first.
    ///
    /// Returns `Some(RollbackFailed)` when an entry did not reverse. The
    /// core's state is then unknown, so this fail-stops it, and every task
    /// of the batch reports that code.
    pub(super) fn abandon_batched_puts(
        &mut self,
        batch: &[ExecutionTask],
        results: &mut [Result<PointPutOutcome, Response>],
    ) -> Option<ErrorCode> {
        let mut undone: crate::Result<()> = Ok(());
        for (task, result) in batch.iter().zip(results.iter_mut()).rev() {
            let PhysicalPlan::Document(DocumentOp::PointPut {
                collection,
                surrogate,
                ..
            }) = task.plan()
            else {
                continue;
            };
            let database_id = task.request.database_id.as_u64();
            let tid = task.request.tenant_id.as_u64();
            let key = crate::engine::document::store::StorageKey::for_surrogate(*surrogate);
            // A failed put can have cached its row before it failed.
            self.doc_cache
                .invalidate(database_id, tid, collection.as_str(), &key);
            if let Ok(outcome) = result {
                let memory_undo = std::mem::take(&mut outcome.memory_undo);
                let row = self.undo_memory_effects(database_id, tid, memory_undo);
                undone = undone.and(row);
            }
        }
        let fatal = ErrorCode::from(undone.err()?);
        self.fail_stop_on_rollback_code(&fatal);
        Some(fatal)
    }

    /// Whether a put requires the canonical row-image hooks and statement boundary.
    /// Shared batches bypass these hooks, so these puts run through `poll_one`.
    ///
    /// A pinned put judges by its pinned config, so the hooks come from its
    /// pin: the current config when the digests match, else the pin's wire
    /// form. A put that carries no pin of its collection, or whose pin does
    /// not decode, needs no hook: the batch refuses it before any write.
    pub(super) fn requires_point_put_hooks(&self, task: &ExecutionTask) -> bool {
        let PhysicalPlan::Document(DocumentOp::PointPut { collection, .. }) = task.plan() else {
            return false;
        };
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.as_str().to_string(),
        );
        let current = self.doc_configs.get(&key);
        let hooks = |enforcement: &nodedb_physical::physical_plan::EnforcementOptions| {
            enforcement.hash_chain || enforcement.has_image_enforcement()
        };
        let Some(pins) = task.request.config_pins.as_deref() else {
            return current.is_some_and(|config| hooks(&config.enforcement));
        };
        let Some(pin) = pins.config_named(
            task.request.database_id,
            task.request.tenant_id,
            collection.as_str(),
        ) else {
            return false;
        };
        if let Some(config) = current
            && config.digest != 0
            && config.digest == pin.digest
        {
            return hooks(&config.enforcement);
        }
        match zerompk::from_msgpack::<nodedb_physical::physical_plan::DocConfigWire>(
            pin.wire.as_slice(),
        ) {
            Ok(wire) => hooks(&wire.enforcement),
            Err(_) => false,
        }
    }

    /// Store the write sets of the journalled tasks of `batch`, finish the
    /// journalled run, then send every response.
    pub(super) fn finish_journalled_batch(
        &mut self,
        batch: &[ExecutionTask],
        groups: Vec<Option<JournalGroup>>,
        mut responses: Vec<(Response, crate::diag::LostResponseWrite)>,
    ) {
        if groups.iter().any(Option::is_some) {
            let mut captures = Vec::new();
            let mut unstored = None;
            for ((task, group), (response, _)) in batch.iter().zip(groups).zip(&responses) {
                let Some(group) = group else {
                    continue;
                };
                match self.write_set_capture(task, group, response) {
                    Ok(capture) => captures.push(capture),
                    Err(error) => unstored = Some(error),
                }
            }
            let stored = if let Some(error) = unstored {
                self.abandon_journalled(&error);
                Err(error)
            } else {
                self.finish_journalled(&captures)
            };
            if let Err(error) = stored {
                let code = ErrorCode::from(error);
                for (response, _) in &mut responses {
                    response.status = Status::Error;
                    response.error_code = Some(Box::new(code.clone()));
                }
            }
        }
        for (response, write) in responses {
            self.send_response(response, write);
        }
    }
}
