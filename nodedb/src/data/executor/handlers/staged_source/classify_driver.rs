// SPDX-License-Identifier: BUSL-1.1

//! Top-level fast-path vs grace-hash classification drivers for
//! `UpdateFromJoin` and `Merge`.

use std::path::Path;

use nodedb_physical::physical_plan::StagedClassifyPage;
use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind as MergeClauseKindOp,
};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

use super::cursor::ClassifyCursor;
use super::fast_classify::{StagedMergeCtx, StagedUfCtx};
use super::grace_loop::{
    GraceMergeParams, GraceUpdateJoinParams, run_grace_merge, run_grace_update_from_join,
};
use super::grace_target::{GraceTargetParams, partition_target_rows};
use super::stage_direct::ClassifySink;
use super::store::{FinishedSource, MIN_PART_BUDGET_BYTES, PARTITIONS, PartitionStream};

fn per_partition_budget_for(materialize_cap: usize) -> usize {
    if materialize_cap == 0 {
        0
    } else {
        (materialize_cap / PARTITIONS).max(MIN_PART_BUDGET_BYTES)
    }
}

impl CoreLoop {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn classify_staged_update_from_join(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        stage_id: u64,
        stage_direct: bool,
        max_part_bytes: usize,
        finished: Option<FinishedSource>,
        tgt_dir: &Path,
        tgt_lease: &mut SpillLease,
        ctx: StagedUfCtx<'_>,
        now: i64,
    ) -> crate::Result<(StagedClassifyPage, Option<ClassifyCursor>)> {
        let mut sink = ClassifySink::new(
            self,
            txn_id,
            stage_id,
            tid,
            task.request.database_id.as_u64(),
            ctx.target_collection,
            stage_direct,
            max_part_bytes,
            ctx.returning,
            ctx.rls_filters,
            ctx.rls_write_check,
            ctx.declared_primary_key,
            &task.request.user_roles,
        )?;
        let Some(src) = finished else {
            return sink.finish(self, now);
        };
        if src.total_rows == 0 {
            return sink.finish(self, now);
        }

        let sys_from = self.bitemporal_ordinal();
        let materialize_cap = self.query_tuning.max_scan_result_bytes;
        let fast_path =
            !src.any_spilled && (materialize_cap == 0 || src.total_bytes <= materialize_cap as u64);

        let res = if fast_path {
            self.run_fast_update_from_join(
                &mut sink,
                src,
                &ctx,
                sys_from,
                materialize_cap,
                stage_id,
            )
        } else {
            let src_non_empty: Vec<bool> = src.partitions.iter().map(|p| !p.is_empty()).collect();
            let target_parts = partition_target_rows(
                self,
                GraceTargetParams {
                    txn_id,
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    target_collection: ctx.target_collection,
                    target_join_col: ctx.target_join_col,
                    target_cut: ctx.target_cut,
                    filters: Some(ctx.filters),
                    strict_schema: sink.strict_schema.as_ref(),
                    identity_column: &sink.identity_column,
                    inject_identity: false,
                    is_merge_with_not_matched_by_source: false,
                    per_partition_budget: per_partition_budget_for(materialize_cap),
                    tgt_spill_dir: tgt_dir,
                    src_non_empty: &src_non_empty,
                },
                tgt_lease,
            )?;
            run_grace_update_from_join(
                self,
                &mut sink,
                src.partitions,
                target_parts.partitions,
                GraceUpdateJoinParams {
                    statement: "UPDATE ... FROM",
                    source_label: &src.source_label,
                    source_alias: ctx.source_alias,
                    target_join_col: ctx.target_join_col,
                    source_join_col: &src.join_col,
                    updates: ctx.updates,
                    declared_primary_key: ctx.declared_primary_key,
                    sys_from,
                    materialize_cap,
                    tgt_spill_dir: tgt_dir,
                },
                tgt_lease,
            )
        };
        if let Err(e) = res {
            sink.cleanup_aborted();
            return Err(e);
        }
        sink.finish(self, now)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn classify_staged_merge(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        stage_id: u64,
        stage_direct: bool,
        max_part_bytes: usize,
        finished: Option<FinishedSource>,
        tgt_dir: &Path,
        tgt_lease: &mut SpillLease,
        ctx: StagedMergeCtx<'_>,
        now: i64,
    ) -> crate::Result<(StagedClassifyPage, Option<ClassifyCursor>)> {
        let mut sink = ClassifySink::new(
            self,
            txn_id,
            stage_id,
            tid,
            task.request.database_id.as_u64(),
            ctx.target_collection,
            stage_direct,
            max_part_bytes,
            ctx.returning,
            ctx.rls_filters,
            ctx.rls_write_check,
            ctx.declared_primary_key,
            &task.request.user_roles,
        )?;
        let src = finished.unwrap_or_else(|| FinishedSource {
            source_label: ctx.source_label.clone(),
            join_col: ctx.source_join_col.to_owned(),
            total_rows: 0,
            total_bytes: 0,
            any_spilled: false,
            partitions: (0..PARTITIONS).map(|_| PartitionStream::Empty).collect(),
            null_partition: PartitionStream::Empty,
            lease: None,
        });

        let has_not_matched_insert = ctx.clauses.iter().any(|c| {
            c.kind == MergeClauseKindOp::NotMatched
                && matches!(c.action, MergeActionOp::Insert { .. })
        });
        let has_not_matched_by_source = ctx
            .clauses
            .iter()
            .any(|c| c.kind == MergeClauseKindOp::NotMatchedBySource);
        let materialize_cap = self.query_tuning.max_scan_result_bytes;
        let fast_path =
            !src.any_spilled && (materialize_cap == 0 || src.total_bytes <= materialize_cap as u64);

        let res = if fast_path {
            self.run_fast_merge(
                &mut sink,
                src,
                &ctx,
                has_not_matched_insert,
                materialize_cap,
                stage_id,
            )
        } else {
            let total_source_rows = src.total_rows;
            let src_non_empty: Vec<bool> = src.partitions.iter().map(|p| !p.is_empty()).collect();
            let target_parts = partition_target_rows(
                self,
                GraceTargetParams {
                    txn_id,
                    database_id: task.request.database_id.as_u64(),
                    tid,
                    target_collection: ctx.target_collection,
                    target_join_col: ctx.target_join_col,
                    target_cut: ctx.target_cut,
                    filters: None,
                    strict_schema: sink.strict_schema.as_ref(),
                    identity_column: &sink.identity_column,
                    inject_identity: true,
                    is_merge_with_not_matched_by_source: has_not_matched_by_source,
                    per_partition_budget: per_partition_budget_for(materialize_cap),
                    tgt_spill_dir: tgt_dir,
                    src_non_empty: &src_non_empty,
                },
                tgt_lease,
            )?;
            run_grace_merge(
                self,
                &mut sink,
                src.partitions,
                target_parts.partitions,
                src.null_partition,
                target_parts.not_matched_by_source,
                GraceMergeParams {
                    source_label: &src.source_label,
                    source_alias: ctx.source_alias,
                    target_join_col: ctx.target_join_col,
                    source_join_col: &src.join_col,
                    clauses: ctx.clauses,
                    declared_primary_key: ctx.declared_primary_key,
                    total_source_rows,
                    has_not_matched_insert,
                    materialize_cap,
                    tgt_spill_dir: tgt_dir,
                },
                tgt_lease,
            )
        };
        if let Err(e) = res {
            sink.cleanup_aborted();
            return Err(e);
        }
        sink.finish(self, now)
    }
}
