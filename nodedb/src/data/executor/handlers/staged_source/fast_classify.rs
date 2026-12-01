// SPDX-License-Identifier: BUSL-1.1

//! Fast in-memory classification path for small staged sources that fit inside
//! `max_scan_result_bytes` without spilling.

use std::collections::HashSet;

use nodedb_physical::physical_plan::document::merge_types::MergeClauseOp;
use nodedb_physical::physical_plan::{ReturningSpec, UpdateValue, ValidTimeBounds};
use nodedb_types::{RlsWriteCheck, TenantId};

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join_source_map::JoinSource;
use crate::data::executor::handlers::merge_orchestrated::plan::{
    MergeRowCtx, classify_merge_insert_row,
};
use crate::data::executor::handlers::update_from_join_collect::UpdateFromJoinRowCtx;
use crate::data::executor::handlers::update_from_join_types::ResolvedUpdateRow;

use super::direct_buffer::{DirectOverlayBuffer, direct_buffer_spill_path};
use super::stage_direct::ClassifySink;
use super::store::{FinishedSource, PartitionStream};

pub(super) struct StagedUfCtx<'a> {
    pub target_collection: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub updates: &'a [(String, UpdateValue)],
    pub filters: &'a [ScanFilter],
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub declared_primary_key: Option<&'a str>,
    pub target_cut: Option<i64>,
}

pub(super) struct StagedMergeCtx<'a> {
    pub target_collection: &'a str,
    pub source_label: String,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub clauses: &'a [MergeClauseOp],
    pub returning: Option<&'a ReturningSpec>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a RlsWriteCheck,
    pub declared_primary_key: Option<&'a str>,
    pub target_cut: Option<i64>,
}

impl CoreLoop {
    pub(super) fn run_fast_update_from_join(
        &mut self,
        sink: &mut ClassifySink<'_>,
        src: FinishedSource,
        ctx: &StagedUfCtx<'_>,
        sys_from: i64,
        materialize_cap: usize,
        stage_id: u64,
    ) -> crate::Result<()> {
        let all_iter = src
            .partitions
            .into_iter()
            .chain(std::iter::once(src.null_partition))
            .map(PartitionStream::into_iter)
            .collect::<crate::Result<Vec<_>>>()?
            .into_iter()
            .flatten();
        let source_map = JoinSource::build_indexed(
            "UPDATE ... FROM",
            &src.source_label,
            &src.join_col,
            usize::try_from(src.total_rows).unwrap_or(0),
            all_iter,
        )?;
        let install = self.install_doc_config(&sink.coll_key)?;
        let crs = self.install_crs_context();
        let mut direct_buf = sink.stage_direct.then(|| {
            DirectOverlayBuffer::new(
                materialize_cap,
                direct_buffer_spill_path(&self.data_dir, self.core_id, sink.txn_id, stage_id),
                self.spill_quota.lease(TenantId::new(sink.tid), true),
            )
        });
        let mut staged_rows = Vec::new();
        let scan_res = self.for_each_target_row(
            sink.txn_id,
            sink.database_id,
            sink.tid,
            ctx.target_collection,
            ctx.target_cut,
            Some(ctx.filters),
            |key, body| {
                let valid = if sink.stage_direct {
                    self.resolve_target_valid(
                        sink.bitemporal,
                        sink.database_id,
                        sink.tid,
                        sink.txn_id,
                        ctx.target_collection,
                        key,
                    )?
                } else {
                    ValidTimeBounds::ALL_TIME
                };
                let resolved = {
                    let row_ctx = UpdateFromJoinRowCtx {
                        target_collection: ctx.target_collection,
                        source_alias: ctx.source_alias,
                        target_join_col: ctx.target_join_col,
                        updates: ctx.updates,
                        source_map: &source_map,
                        strict_schema: sink.strict_schema.as_ref(),
                        install,
                        crs: &crs,
                        config_key: &sink.coll_key,
                        declared_primary_key: ctx.declared_primary_key,
                        sys_from,
                    };
                    self.classify_update_from_join_row(&row_ctx, key, body.to_vec(), valid)?
                };
                if let Some(resolved) = resolved {
                    if let Some(buf) = direct_buf.as_mut() {
                        sink.buffer_update_from_join(self, resolved, valid, buf)?;
                    } else {
                        staged_rows.push((resolved.key, resolved.body, resolved.old_body));
                    }
                }
                Ok(())
            },
        );
        if let Err(e) = scan_res {
            if let Some(buf) = direct_buf {
                buf.cleanup_aborted();
            }
            return Err(e);
        }
        if let Some(buf) = direct_buf {
            let coll_key = sink.coll_key.clone();
            buf.apply_into_overlay(self, sink.txn_id, &coll_key)?;
        } else {
            for (key, body, old_body) in staged_rows {
                sink.record_update_from_join(
                    self,
                    ResolvedUpdateRow {
                        key,
                        body,
                        old_body,
                        doc: serde_json::Value::Null,
                    },
                    ValidTimeBounds::ALL_TIME,
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn run_fast_merge(
        &mut self,
        sink: &mut ClassifySink<'_>,
        src: FinishedSource,
        ctx: &StagedMergeCtx<'_>,
        has_not_matched_insert: bool,
        materialize_cap: usize,
        stage_id: u64,
    ) -> crate::Result<()> {
        let total_source_rows = src.total_rows;
        let all_iter = src
            .partitions
            .into_iter()
            .chain(std::iter::once(src.null_partition))
            .map(PartitionStream::into_iter)
            .collect::<crate::Result<Vec<_>>>()?
            .into_iter()
            .flatten();
        let source_map = JoinSource::build_indexed(
            "MERGE",
            &src.source_label,
            &src.join_col,
            usize::try_from(total_source_rows).unwrap_or(0),
            all_iter,
        )?;
        let crs = self.crs_context();
        let mut matched_indices: HashSet<u64> = HashSet::new();
        let mut target_pos = 0usize;
        let mut direct_buf = sink.stage_direct.then(|| {
            DirectOverlayBuffer::new(
                materialize_cap,
                direct_buffer_spill_path(&self.data_dir, self.core_id, sink.txn_id, stage_id),
                self.spill_quota.lease(TenantId::new(sink.tid), true),
            )
        });
        let mut expand_actions = Vec::new();
        let scan_res = self.for_each_target_row(
            sink.txn_id,
            sink.database_id,
            sink.tid,
            ctx.target_collection,
            ctx.target_cut,
            None,
            |key, body| {
                let pos = target_pos;
                target_pos = target_pos.saturating_add(1);
                let (matched_idx, action) = {
                    let row_ctx = MergeRowCtx {
                        target_collection: ctx.target_collection,
                        source_alias: ctx.source_alias,
                        target_join_col: ctx.target_join_col,
                        clauses: ctx.clauses,
                        strict_schema: &sink.strict_schema,
                        identity_column: &sink.identity_column,
                        config_key: &sink.coll_key,
                        declared_primary_key: ctx.declared_primary_key,
                        total_source_rows,
                        crs: &crs,
                    };
                    self.classify_merge_target_row(&row_ctx, &source_map, key, body, pos)?
                };
                if let Some(idx) = matched_idx {
                    matched_indices.insert(idx);
                }
                if let Some(act) = action {
                    if let Some(buf) = direct_buf.as_mut() {
                        sink.buffer_merge_target(self, act, body, buf)?;
                    } else {
                        expand_actions.push(act);
                    }
                }
                Ok(())
            },
        );
        if let Err(e) = scan_res {
            if let Some(buf) = direct_buf {
                buf.cleanup_aborted();
            }
            return Err(e);
        }
        if let Some(buf) = direct_buf {
            let coll_key = sink.coll_key.clone();
            buf.apply_into_overlay(self, sink.txn_id, &coll_key)?;
        } else {
            for act in expand_actions {
                sink.record_merge_target(self, act, &[])?;
            }
        }
        if has_not_matched_insert {
            for src_row in source_map.rows() {
                let idx = u64::try_from(src_row.index).unwrap_or(u64::MAX);
                if matched_indices.contains(&idx) {
                    continue;
                }
                if let Some(ins) = classify_merge_insert_row(
                    ctx.clauses,
                    ctx.source_alias,
                    &crs,
                    idx,
                    &src_row.doc,
                )? {
                    sink.record_merge_insert(ins)?;
                }
            }
        }
        Ok(())
    }
}
