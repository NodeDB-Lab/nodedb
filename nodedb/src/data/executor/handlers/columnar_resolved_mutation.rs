// SPDX-License-Identifier: BUSL-1.1

//! Columnar UPDATE/DELETE handlers for a Control-Plane-resolved row set
//! (`ColumnarOp::ResolvedUpdate` / `ColumnarOp::ResolvedDelete`).
//!
//! These exist for a collection carrying an RLS write policy. Unlike the
//! predicate forms in `columnar_mutation.rs`, the Control Plane already
//! resolved the predicate to concrete rows and decided the policy against
//! their exact images while the writing identity was live — the plan carries
//! the verdict (`rls_write_check: RlsWriteCheck::DecidedEarlierInRequest`),
//! not a predicate to re-evaluate. There is no filter scan here: the rows/PKs
//! shipped on the plan are the entire apply set.
//!
//! ## Drift check
//!
//! Between the Control Plane resolving the rows and this apply running, the
//! committed log may have advanced (a concurrent write on another connection,
//! replicated ahead of this one). Every replica must reach the SAME decision
//! on a shipped row that no longer exists, or replicas diverge. So every
//! shipped PK is verified present in the engine's PK index BEFORE the first
//! mutation; if any is missing, nothing is mutated and the caller gets
//! `ErrorCode::OllpRetryRequired` — the same retry contract
//! `admit_bulk_predicate_write` uses for OLLP surrogate-set drift (see
//! `handlers/bulk_dml/admission.rs`). This check runs unconditionally on every
//! replica (not leader-gated): each one applies the check against its own
//! committed log prefix, so leader and followers reach the same verdict.

use nodedb_columnar::pk_index::encode_pk;
use nodedb_physical::physical_plan::ReturningSpec;
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation_apply::ColumnarDeleteMode;
use crate::data::executor::handlers::columnar_write::coerce_columnar_row;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::task::ExecutionTask;

/// Parameters for [`CoreLoop::execute_columnar_resolved_update`].
pub(in crate::data::executor) struct ColumnarResolvedUpdate<'a> {
    pub collection: &'a str,
    pub rows: &'a [(Value, Vec<Value>)],
    pub system_from: Option<i64>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Parameters for [`CoreLoop::execute_columnar_resolved_update_checked`].
pub struct CheckedColumnarResolvedUpdate<'a> {
    pub collection: &'a str,
    pub rows: &'a [(Value, Vec<Value>)],
    pub expected_versions: &'a [i64],
    pub system_from: Option<i64>,
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Parameters for [`CoreLoop::execute_columnar_resolved_delete`].
///
/// Carries no `rls_write_check`: a delete has no post-image to decide, and the
/// Control Plane already decided the pre-image while resolving the row set.
pub(in crate::data::executor) struct ColumnarResolvedDelete<'a> {
    pub collection: &'a str,
    pub pks: &'a [Value],
    pub system_from: Option<i64>,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
}

/// Parameters for [`CoreLoop::execute_columnar_resolved_delete_checked`].
pub struct CheckedColumnarResolvedDelete<'a> {
    pub collection: &'a str,
    pub pks: &'a [Value],
    pub expected_versions: &'a [i64],
    pub system_from: Option<i64>,
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
}

pub(in crate::data::executor) fn check_resolved_drift<'a>(
    engine: &nodedb_columnar::MutationEngine,
    pks: impl ExactSizeIterator<Item = &'a Value>,
    expected_versions: Option<&[i64]>,
    op_name: &str,
) -> Result<(), ErrorCode> {
    match expected_versions {
        Some(versions) => {
            if pks.len() != versions.len() {
                return Err(ErrorCode::Internal {
                    detail: format!(
                        "columnar resolved {op_name}: row count ({}) differs from expected_versions ({})",
                        pks.len(),
                        versions.len()
                    ),
                });
            }
            for (pk, &expected) in pks.zip(versions) {
                let pk_bytes = encode_pk(pk);
                if engine.row_sys_from_by_pk(&pk_bytes) != Some(expected) {
                    return Err(ErrorCode::OllpRetryRequired);
                }
            }
        }
        None => {
            for pk in pks {
                let pk_bytes = encode_pk(pk);
                if engine.pk_index().get(&pk_bytes).is_none() {
                    return Err(ErrorCode::OllpRetryRequired);
                }
            }
        }
    }
    Ok(())
}

impl CoreLoop {
    /// Handle `ColumnarOp::ResolvedUpdate`: apply the shipped `(pk, post_image)`
    /// rows when every live row version matches `expected_versions`, rejecting
    /// concurrent PK or non-PK mutations with `OllpRetryRequired`.
    pub fn execute_columnar_resolved_update_checked(
        &mut self,
        task: &ExecutionTask,
        dml: CheckedColumnarResolvedUpdate<'_>,
    ) -> Response {
        let base = ColumnarResolvedUpdate {
            collection: dml.collection,
            rows: dml.rows,
            system_from: dml.system_from,
            rls_write_check: dml.rls_write_check,
            returning: dml.returning,
            rls_filters: dml.rls_filters,
        };
        self.execute_columnar_resolved_update_inner(task, base, Some(dml.expected_versions), None)
    }

    /// Handle `ColumnarOp::ResolvedUpdate`: apply exactly the shipped
    /// `(pk, post-image)` rows, no filter scan, no assignment recomputation.
    pub(in crate::data::executor) fn execute_columnar_resolved_update(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarResolvedUpdate<'_>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        self.execute_columnar_resolved_update_inner(task, dml, None, undo_log)
    }

    fn execute_columnar_resolved_update_inner(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarResolvedUpdate<'_>,
        expected_versions: Option<&[i64]>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let ColumnarResolvedUpdate {
            collection,
            rows,
            system_from,
            rls_write_check,
            returning,
            rls_filters,
        } = dml;
        debug!(core = self.core_id, %collection, "columnar resolved update");

        if let Some(versions) = expected_versions
            && versions.len() != rows.len()
        {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "columnar resolved UPDATE: row count ({}) differs from expected_versions ({})",
                        rows.len(),
                        versions.len()
                    ),
                },
            );
        }

        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = match self.columnar_engines.get(&key) {
            Some(e) => e,
            None => {
                if self.doc_configs.contains_key(&key) {
                    if rows.is_empty() {
                        return self.columnar_dml_response(
                            task,
                            0,
                            returning,
                            rls_filters,
                            None,
                            &[],
                        );
                    }
                    return self.response_error(task, ErrorCode::OllpRetryRequired);
                }
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                );
            }
        };

        let schema = engine.schema().clone();
        if !schema.columns.iter().any(|c| c.primary_key) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar UPDATE requires a PRIMARY KEY column".into(),
                },
            );
        }

        // Drift check BEFORE any mutation: verify PK presence and live row version.
        if let Err(code) = check_resolved_drift(
            engine,
            rows.iter().map(|(pk, _)| pk),
            expected_versions,
            "UPDATE",
        ) {
            return self.response_error(task, code);
        }

        // Every shipped post-image meets the declared column rule before the
        // policy decides it and before the first row changes. The Control
        // Plane computed these values, so a value past a declared width
        // refuses the statement whole.
        let mut rows = rows.to_vec();
        for (_, new_row) in &mut rows {
            if let Err(e) = coerce_columnar_row(&schema, new_row) {
                return self.response_error(task, e);
            }
        }

        // The gate stays on every write path even though `DecidedEarlierInRequest`
        // makes this a no-op — a single path that skips it entirely is a hole
        // future callers can fall into.
        for (_pk, new_row) in &rows {
            if let Err(error) = crate::data::executor::handlers::rls_write_gate::admit_columnar_row(
                rls_write_check,
                new_row,
                &schema,
                task.request.tenant_id.as_u64(),
                collection,
                &self.crs_context(),
            ) {
                return self.response_error(task, error);
            }
            if let Err(error) = self.check_columnar_constraints(
                key.0.as_u64(),
                key.1.as_u64(),
                collection,
                &schema,
                new_row,
            ) {
                return self.response_error(task, error);
            }
        }

        let row_count_before = engine.memtable().row_count();
        let mut undo_log = undo_log;
        let outcome = match self.apply_columnar_update_rows(
            task,
            &key,
            &schema,
            &rows,
            system_from,
            undo_log.as_deref_mut(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, e),
        };
        let affected = outcome.affected;

        if let Some(log) = undo_log {
            log.push(UndoEntry::ColumnarUpdate {
                collection_key: key,
                row_count_before,
                inserted_pks: outcome.inserted_pks,
                displaced: outcome.displaced,
                restored: outcome.restored,
            });
        }

        // Same floor-advance rationale as `execute_columnar_update`: an
        // UPDATE that mutated rows without raising the floor would sit above
        // a checkpoint stamp that already contains it, and replay would
        // duplicate the row.
        if affected > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                collection,
            );
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            if self.columnar_emits_events(task, collection) {
                self.emit_columnar_update_events(
                    task,
                    collection,
                    &schema,
                    &outcome.pre_images,
                    &outcome.post_images,
                    &outcome.event_surrogates,
                );
            }
        }

        debug!(core = self.core_id, %collection, affected, "columnar resolved update complete");
        self.columnar_dml_response(
            task,
            affected,
            returning,
            rls_filters,
            Some(&schema),
            &outcome.post_images,
        )
    }

    /// Handle `ColumnarOp::ResolvedDelete`: remove the shipped PKs when every
    /// live row version matches `expected_versions`, rejecting concurrent PK or
    /// non-PK mutations with `OllpRetryRequired`.
    pub fn execute_columnar_resolved_delete_checked(
        &mut self,
        task: &ExecutionTask,
        dml: CheckedColumnarResolvedDelete<'_>,
    ) -> Response {
        let base = ColumnarResolvedDelete {
            collection: dml.collection,
            pks: dml.pks,
            system_from: dml.system_from,
            returning: dml.returning,
            rls_filters: dml.rls_filters,
        };
        self.execute_columnar_resolved_delete_inner(task, base, Some(dml.expected_versions), None)
    }

    /// Handle `ColumnarOp::ResolvedDelete`: remove exactly the shipped PKs,
    /// no filter scan.
    pub(in crate::data::executor) fn execute_columnar_resolved_delete(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarResolvedDelete<'_>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        self.execute_columnar_resolved_delete_inner(task, dml, None, undo_log)
    }

    fn execute_columnar_resolved_delete_inner(
        &mut self,
        task: &ExecutionTask,
        dml: ColumnarResolvedDelete<'_>,
        expected_versions: Option<&[i64]>,
        undo_log: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let ColumnarResolvedDelete {
            collection,
            pks,
            system_from,
            returning,
            rls_filters,
        } = dml;
        debug!(core = self.core_id, %collection, "columnar resolved delete");

        if let Some(versions) = expected_versions
            && versions.len() != pks.len()
        {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "columnar resolved DELETE: pk count ({}) differs from expected_versions ({})",
                        pks.len(),
                        versions.len()
                    ),
                },
            );
        }

        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = match self.columnar_engines.get(&key) {
            Some(e) => e,
            None => {
                if self.doc_configs.contains_key(&key) {
                    if pks.is_empty() {
                        return self.columnar_dml_response(
                            task,
                            0,
                            returning,
                            rls_filters,
                            None,
                            &[],
                        );
                    }
                    return self.response_error(task, ErrorCode::OllpRetryRequired);
                }
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("columnar engine not found for collection '{collection}'"),
                    },
                );
            }
        };

        let schema = engine.schema().clone();
        if !schema.columns.iter().any(|c| c.primary_key) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "columnar DELETE requires a PRIMARY KEY column".into(),
                },
            );
        }

        // Drift check BEFORE any mutation: verify PK presence and live row version.
        if let Err(code) = check_resolved_drift(engine, pks.iter(), expected_versions, "DELETE") {
            return self.response_error(task, code);
        }

        // Read pre-images before tombstoning so RETURNING and Event Plane events
        // observe the removed rows.
        let emit_events = self.columnar_emits_events(task, collection);
        let pre_images = if returning.is_some() || emit_events {
            let mut out = Vec::with_capacity(pks.len());
            for pk in pks {
                let row = match self.read_columnar_row_by_pk(&key, &encode_pk(pk)) {
                    Ok(Some(row)) => row,
                    Ok(None) => return self.response_error(task, ErrorCode::OllpRetryRequired),
                    Err(e) => return self.response_error(task, e),
                };
                out.push(row);
            }
            out
        } else {
            Vec::new()
        };

        let mut undo_log = undo_log;
        let outcome = match self.apply_columnar_delete_pks(
            &key,
            &schema,
            pks,
            ColumnarDeleteMode::Close { system_from },
            undo_log.as_deref_mut(),
        ) {
            Ok(outcome) => outcome,
            Err(e) => return self.response_error(task, e),
        };
        let affected = outcome.affected;

        if let Some(log) = undo_log {
            log.push(outcome.undo_entry(key));
        }

        if affected > 0 {
            self.invalidate_aggregate_cache_for_collection(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                collection,
            );
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            if emit_events {
                for row in &pre_images {
                    let row_id = crate::data::executor::handlers::columnar_write::columnar_row_id(
                        &schema, row, None,
                    );
                    self.emit_columnar_row_event(
                        task,
                        collection,
                        &schema,
                        crate::event::WriteOp::Delete,
                        row_id,
                        None,
                        Some(row),
                    );
                }
            }
        }

        debug!(core = self.core_id, %collection, affected, "columnar resolved delete complete");
        self.columnar_dml_response(
            task,
            affected,
            returning,
            rls_filters,
            Some(&schema),
            &pre_images,
        )
    }
}

#[cfg(test)]
#[path = "columnar_resolved_mutation_tests.rs"]
mod tests;
