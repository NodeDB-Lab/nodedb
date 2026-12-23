// SPDX-License-Identifier: BUSL-1.1

//! Dispatch for ColumnarOp variants (scan, insert, update, delete).

use crate::bridge::envelope::{Admission, Response};
use nodedb_physical::physical_plan::ColumnarOp;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
use crate::data::executor::handlers::columnar_read::ColumnarScanParams;
use crate::data::executor::handlers::columnar_resolved_mutation::{
    CheckedColumnarResolvedDelete, CheckedColumnarResolvedUpdate, ColumnarResolvedDelete,
    ColumnarResolvedUpdate,
};
use crate::data::executor::handlers::columnar_truncate::TruncateHistory;
use crate::data::executor::handlers::columnar_update_prepare::MovedRowSurrogates;
use crate::data::executor::handlers::transaction::stage_write::StageColumnarUpdateParams;
use crate::data::executor::handlers::write_match_cut::{autocommit_match_cut, write_match_cut};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(super) fn dispatch_columnar(&mut self, task: &ExecutionTask, op: &ColumnarOp) -> Response {
        match op {
            ColumnarOp::Scan {
                collection,
                projection,
                limit,
                filters,
                rls_filters,
                sort_keys,
                system_time,
                valid_at_ms,
                prefilter,
                computed_columns,
            } => self.execute_columnar_scan(
                task,
                ColumnarScanParams {
                    collection: collection.as_str(),
                    projection,
                    limit: *limit,
                    filters,
                    rls_filters,
                    sort_keys,
                    system_time: *system_time,
                    valid_at_ms: *valid_at_ms,
                    prefilter: prefilter.as_ref(),
                    computed_columns,
                    txn_id: task.request.txn_id,
                },
            ),

            ColumnarOp::Insert {
                collection,
                payload,
                format,
                intent,
                on_conflict_updates,
                surrogates,
                schema_bytes,
                provenance,
                wal_lsn: _,
                system_from,
                restored_versions,
                rls_write_check,
                returning,
                rls_filters,
            } => {
                if matches!(task.request.admission, Admission::Admitted)
                    && let Some(r) =
                        self.check_engine_pressure(task, nodedb_mem::EngineId::Columnar)
                {
                    return r;
                }
                self.execute_columnar_insert(
                    task,
                    crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
                        collection: collection.as_str(),
                        payload,
                        format,
                        intent: *intent,
                        on_conflict_updates,
                        surrogates,
                        schema_bytes,
                        provenance: provenance.as_ref(),
                        system_from: *system_from,
                        restored_versions,
                        rls_write_check,
                        returning: returning.as_ref(),
                        rls_filters,
                        spatial_undo: None,
                    },
                )
            }

            ColumnarOp::Update {
                collection,
                filters,
                updates,
                system_from,
                rls_write_check,
                system_time,
                returning,
                rls_filters,
                // An update that assigns a key column reaches the apply as a
                // `ResolvedUpdate`. One that moves a row here is refused.
                assigns_key: _,
            } => {
                if let Err(e) = autocommit_match_cut(system_time, "a columnar predicate UPDATE") {
                    return self.response_error(task, e);
                }
                if matches!(task.request.admission, Admission::Admitted)
                    && let Some(r) =
                        self.check_engine_pressure(task, nodedb_mem::EngineId::Columnar)
                {
                    return r;
                }
                self.execute_columnar_update(
                    task,
                    ColumnarDml {
                        collection: collection.as_str(),
                        filter_bytes: filters,
                        system_from: *system_from,
                        rls_write_check,
                        returning: returning.as_ref(),
                        rls_filters,
                    },
                    updates,
                    MovedRowSurrogates::Bound(&[]),
                    None,
                )
            }

            ColumnarOp::Delete {
                collection,
                filters,
                system_from,
                rls_write_check,
                system_time,
                returning,
                rls_filters,
                limit,
            } => {
                if let Err(e) = autocommit_match_cut(system_time, "a columnar predicate DELETE") {
                    return self.response_error(task, e);
                }
                self.execute_columnar_delete(
                    task,
                    ColumnarDml {
                        collection: collection.as_str(),
                        filter_bytes: filters,
                        system_from: *system_from,
                        rls_write_check,
                        returning: returning.as_ref(),
                        rls_filters,
                    },
                    None,
                    *limit,
                )
            }

            ColumnarOp::MaterializeScan {
                collection,
                cursor,
                count,
                system_as_of_ms,
            } => self.execute_columnar_materialize_scan(
                task,
                collection.as_str(),
                cursor,
                *count,
                *system_as_of_ms,
            ),

            ColumnarOp::ResolvedUpdate {
                collection,
                rows,
                expected_versions,
                system_from,
                rls_write_check,
                returning,
                rls_filters,
                new_surrogates,
            } => {
                if matches!(task.request.admission, Admission::Admitted)
                    && let Some(r) =
                        self.check_engine_pressure(task, nodedb_mem::EngineId::Columnar)
                {
                    return r;
                }
                if !expected_versions.is_empty() {
                    self.execute_columnar_resolved_update_checked(
                        task,
                        CheckedColumnarResolvedUpdate {
                            collection: collection.as_str(),
                            rows,
                            new_surrogates,
                            expected_versions,
                            system_from: *system_from,
                            rls_write_check,
                            returning: returning.as_ref(),
                            rls_filters,
                        },
                    )
                } else {
                    self.execute_columnar_resolved_update(
                        task,
                        ColumnarResolvedUpdate {
                            collection: collection.as_str(),
                            rows,
                            moved: MovedRowSurrogates::Bound(new_surrogates),
                            system_from: *system_from,
                            rls_write_check,
                            returning: returning.as_ref(),
                            rls_filters,
                        },
                        None,
                    )
                }
            }

            ColumnarOp::ResolvedDelete {
                collection,
                pks,
                expected_versions,
                system_from,
                rls_write_check: _,
                provenance,
                returning,
                rls_filters,
            } => match provenance {
                Some(prov) => self.execute_columnar_sync_delete(
                    task,
                    collection.as_str(),
                    pks,
                    *system_from,
                    prov,
                ),
                None if !expected_versions.is_empty() => self
                    .execute_columnar_resolved_delete_checked(
                        task,
                        CheckedColumnarResolvedDelete {
                            collection: collection.as_str(),
                            pks,
                            expected_versions,
                            system_from: *system_from,
                            returning: returning.as_ref(),
                            rls_filters,
                        },
                    ),
                None => self.execute_columnar_resolved_delete(
                    task,
                    ColumnarResolvedDelete {
                        collection: collection.as_str(),
                        pks,
                        system_from: *system_from,
                        returning: returning.as_ref(),
                        rls_filters,
                    },
                    None,
                ),
            },

            ColumnarOp::ResolveDml {
                collection,
                filters,
                updates,
                is_update,
                rls_write_check,
                system_time,
            } => match task.request.txn_id {
                Some(txn_id) if *is_update => {
                    match write_match_cut(system_time, "a columnar predicate UPDATE") {
                        Ok(system_as_of) => {
                            self.execute_columnar_block_resolve(StageColumnarUpdateParams {
                                task,
                                tid: task.request.tenant_id.as_u64(),
                                txn_id,
                                collection: collection.as_str(),
                                filter_bytes: filters,
                                updates,
                                rls_write_check,
                                system_as_of,
                                returning: None,
                            })
                        }
                        Err(e) => self.response_error(task, e),
                    }
                }
                _ => self.execute_columnar_resolve_dml(
                    task,
                    collection.as_str(),
                    filters,
                    updates,
                    *is_update,
                    rls_write_check,
                ),
            },

            ColumnarOp::Truncate {
                collection,
                restart_identity: _,
                system_from,
                erase_history,
                provenance,
            } => {
                let history = TruncateHistory::of(*erase_history, *system_from);
                match provenance {
                    Some(prov) => self.execute_columnar_sync_truncate(
                        task,
                        collection.as_str(),
                        history,
                        prov,
                    ),
                    None => {
                        self.execute_columnar_truncate(task, collection.as_str(), history, None)
                    }
                }
            }
        }
    }
}
