// SPDX-License-Identifier: BUSL-1.1

//! `StageWrite` routing for the columnar-storage family (`ColumnarOp`,
//! `TimeseriesOp`): the columnar arm of `dispatch.rs`, exhaustive over each
//! op enum so a new write variant cannot silently become unstageable.

use nodedb_physical::physical_plan::{ColumnarOp, TimeseriesOp};

use super::{
    StageColumnarDeleteParams, StageColumnarInsertParams, StageColumnarResolvedDeleteParams,
    StageColumnarResolvedUpdateParams, StageColumnarUpdateParams, StageTimeseriesInsertParams,
};
use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::write_match_cut::write_match_cut;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

impl CoreLoop {
    /// Stage a `ColumnarOp` write into `txn_id`'s overlay.
    pub(in crate::data::executor) fn execute_stage_columnar(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &ColumnarOp,
    ) -> Response {
        match op {
            ColumnarOp::Insert {
                collection,
                payload,
                surrogates,
                schema_bytes,
                intent,
                on_conflict_updates,
                rls_write_check,
                ..
            } => self.stage_columnar_insert(StageColumnarInsertParams {
                task,
                tid,
                txn_id,
                collection: collection.as_str(),
                payload,
                surrogates,
                schema_bytes,
                intent: *intent,
                on_conflict_updates,
                rls_write_check,
            }),
            // Predicate DELETE/UPDATE staged at statement time: the affected
            // set resolves against base at the plan's match scope (the block's
            // snapshot) ∪ overlay. Commit replay durably applies.
            ColumnarOp::Delete {
                collection,
                filters,
                system_from: _,
                rls_write_check,
                system_time,
                returning,
                rls_filters,
                limit,
            } => match write_match_cut(system_time, "a columnar predicate DELETE") {
                Ok(system_as_of) => self.stage_columnar_delete(StageColumnarDeleteParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    filter_bytes: filters,
                    rls_write_check,
                    system_as_of,
                    returning: super::stage_returning::StageReturning::of(returning, rls_filters),
                    limit: *limit,
                }),
                Err(e) => self.response_error(task, e),
            },
            ColumnarOp::Update {
                collection,
                filters,
                updates,
                system_from: _,
                rls_write_check,
                system_time,
                returning,
                rls_filters,
                assigns_key: _,
            } => match write_match_cut(system_time, "a columnar predicate UPDATE") {
                Ok(system_as_of) => self.stage_columnar_update(StageColumnarUpdateParams {
                    task,
                    tid,
                    txn_id,
                    collection: collection.as_str(),
                    filter_bytes: filters,
                    updates,
                    rls_write_check,
                    system_as_of,
                    returning: super::stage_returning::StageReturning::of(returning, rls_filters),
                }),
                Err(e) => self.response_error(task, e),
            },
            // Resolved-row-set UPDATE/DELETE: staging locates each shipped PK
            // in base ∪ overlay rather than re-evaluating a predicate.
            ColumnarOp::ResolvedUpdate {
                collection,
                rows,
                expected_versions,
                system_from: _,
                rls_write_check,
                returning,
                rls_filters,
                new_surrogates,
            } => self.stage_columnar_resolved_update(StageColumnarResolvedUpdateParams {
                task,
                tid,
                txn_id,
                collection: collection.as_str(),
                rows,
                new_surrogates,
                expected_versions,
                rls_write_check,
                returning: super::stage_returning::StageReturning::of(returning, rls_filters),
            }),
            ColumnarOp::ResolvedDelete {
                collection,
                pks,
                expected_versions,
                system_from: _,
                rls_write_check: _,
                // Sync frames dispatch outside any transaction, so a staged
                // delete carries no frame provenance.
                provenance: _,
                returning,
                rls_filters,
            } => self.stage_columnar_resolved_delete(StageColumnarResolvedDeleteParams {
                task,
                tid,
                txn_id,
                collection: collection.as_str(),
                pks,
                expected_versions,
                returning: super::stage_returning::StageReturning::of(returning, rls_filters),
            }),
            // An overlay marker hides every base row; COMMIT replays the
            // live truncate.
            // The resolve stamps the transaction's ordinal. A restore never
            // runs inside a transaction, so a staged truncate keeps history.
            ColumnarOp::Truncate {
                collection,
                restart_identity: _,
                system_from: _,
                erase_history: _,
                // As for a staged delete above.
                provenance: _,
            } => self.stage_collection_truncate(task, tid, txn_id, collection.as_str()),
            ColumnarOp::Scan { .. }
            | ColumnarOp::MaterializeScan { .. }
            | ColumnarOp::ResolveDml { .. } => self.stage_not_point_write(task),
        }
    }

    /// Stage a `TimeseriesOp` write into `txn_id`'s overlay.
    pub(super) fn execute_stage_timeseries(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &TimeseriesOp,
    ) -> Response {
        match op {
            TimeseriesOp::Ingest {
                collection,
                payload,
                format,
                surrogates,
                rls_write_check,
                ..
            } => self.stage_timeseries_insert(StageTimeseriesInsertParams {
                task,
                tid,
                txn_id,
                collection: collection.as_str(),
                payload,
                format,
                surrogates,
                rls_write_check,
            }),
            // An overlay marker hides every base row; COMMIT replays the
            // live truncate.
            TimeseriesOp::Truncate {
                collection,
                restart_identity: _,
            } => self.stage_collection_truncate(task, tid, txn_id, collection.as_str()),
            TimeseriesOp::Scan { .. }
            | TimeseriesOp::ResolveIngest(_)
            | TimeseriesOp::ReadAggregate { .. } => self.stage_not_point_write(task),
            // A refresh cut flushes the collection at its log position, which
            // a transaction's staged rows have no place in.
            TimeseriesOp::RefreshAggregate { .. } => self.response_error(
                task,
                crate::bridge::envelope::ErrorCode::Unsupported {
                    detail: "REFRESH CONTINUOUS AGGREGATE runs outside a transaction".into(),
                },
            ),
            // Partition maintenance changes no row, so a transaction stages
            // nothing for it.
            TimeseriesOp::Partitions { .. } => self.response_error(
                task,
                crate::bridge::envelope::ErrorCode::Unsupported {
                    detail: "SHOW PARTITIONS and REWRITE PARTITIONS run outside a transaction"
                        .into(),
                },
            ),
        }
    }
}
