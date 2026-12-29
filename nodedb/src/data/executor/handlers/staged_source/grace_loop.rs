// SPDX-License-Identifier: BUSL-1.1

//! Partition-pair grace-hash classification loop for `UpdateFromJoin` and
//! `Merge` once source partitions have spilled or exceeded `materialize_cap`.

use std::collections::{HashSet, VecDeque};
use std::path::Path;

use nodedb_physical::physical_plan::document::merge_types::MergeClauseOp;
use nodedb_physical::physical_plan::{UpdateValue, ValidTimeBounds};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::join_source_map::JoinSource;
use crate::data::executor::handlers::merge_orchestrated::plan::{
    MergeRowCtx, classify_merge_insert_row,
};
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::update_from_join_collect::UpdateFromJoinRowCtx;

use super::grace_target::{TargetPartition, for_each_in_target_partition, repartition_pair};
use super::stage_direct::ClassifySink;
use super::store::PartitionStream;

pub(super) struct GraceUpdateJoinParams<'a> {
    pub statement: &'a str,
    pub source_label: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub updates: &'a [(String, UpdateValue)],
    pub declared_primary_key: Option<&'a str>,
    pub sys_from: i64,
    pub materialize_cap: usize,
    pub tgt_spill_dir: &'a Path,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_grace_update_from_join(
    core: &mut CoreLoop,
    sink: &mut ClassifySink<'_>,
    src_parts: Vec<PartitionStream>,
    tgt_parts: Vec<TargetPartition>,
    p: GraceUpdateJoinParams<'_>,
    lease: &mut SpillLease,
) -> crate::Result<()> {
    let mut queue: VecDeque<(usize, u64, PartitionStream, TargetPartition)> = VecDeque::new();
    for (sp, tp) in src_parts.into_iter().zip(tgt_parts) {
        if !sp.is_empty() {
            queue.push_back((0, 0, sp, tp));
        }
    }
    let mut repart_seq = 0u64;

    while let Some((depth, seed, sp, tp)) = queue.pop_front() {
        let src_bytes = sp.size_bytes()?;
        if p.materialize_cap != 0 && src_bytes > p.materialize_cap as u64 {
            let (next_seed, children) = repartition_pair(
                depth,
                seed,
                &mut repart_seq,
                p.source_label,
                sp,
                tp,
                p.source_join_col,
                p.target_join_col,
                sink.coll_key.2.as_str(),
                sink.strict_schema.as_ref(),
                &sink.identity_column,
                false,
                p.tgt_spill_dir,
                lease,
            )?;
            for (ss, st) in children {
                if !ss.is_empty() {
                    queue.push_back((depth + 1, next_seed, ss, st));
                }
            }
            continue;
        }

        // Build `JoinSource` even when `tp` is empty so duplicate source keys
        // fail identically to the fast in-memory path.
        let (hint, iter) = sp.into_indexed_rows()?;
        let source_map =
            JoinSource::build_indexed(p.statement, p.source_label, p.source_join_col, hint, iter)?;
        if tp.is_empty() {
            continue;
        }
        for_each_in_target_partition(tp, |key, _seq, body| {
            let valid = if sink.stage_direct {
                core.resolve_target_valid(
                    sink.bitemporal,
                    sink.database_id,
                    sink.tid,
                    sink.txn_id,
                    sink.coll_key.2.as_str(),
                    key,
                )?
            } else {
                ValidTimeBounds::ALL_TIME
            };
            let resolved = {
                let install = core.install_doc_config(&sink.coll_key)?;
                let crs = core.install_crs_context();
                let row_ctx = UpdateFromJoinRowCtx {
                    target_collection: sink.coll_key.2.as_str(),
                    source_alias: p.source_alias,
                    target_join_col: p.target_join_col,
                    updates: p.updates,
                    source_map: &source_map,
                    strict_schema: sink.strict_schema.as_ref(),
                    install,
                    crs: &crs,
                    config_key: &sink.coll_key,
                    declared_primary_key: p.declared_primary_key,
                    sys_from: p.sys_from,
                };
                core.classify_update_from_join_row(&row_ctx, key, body, valid)?
            };
            if let Some(resolved) = resolved {
                sink.record_update_from_join(core, resolved, valid)?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

pub(super) struct GraceMergeParams<'a> {
    pub source_label: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub clauses: &'a [MergeClauseOp],
    pub declared_primary_key: Option<&'a str>,
    pub total_source_rows: u64,
    pub has_not_matched_insert: bool,
    pub materialize_cap: usize,
    pub tgt_spill_dir: &'a Path,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_grace_merge(
    core: &mut CoreLoop,
    sink: &mut ClassifySink<'_>,
    src_parts: Vec<PartitionStream>,
    tgt_parts: Vec<TargetPartition>,
    null_source: PartitionStream,
    nmbs_targets: TargetPartition,
    p: GraceMergeParams<'_>,
    lease: &mut SpillLease,
) -> crate::Result<()> {
    let has_nmbs = p.clauses.iter().any(|c| {
        matches!(
            c.kind,
            nodedb_physical::physical_plan::document::merge_types::MergeClauseKind::NotMatchedBySource
        )
    });
    let mut empty_src_targets: Vec<TargetPartition> = Vec::new();
    let mut queue: VecDeque<(usize, u64, PartitionStream, TargetPartition)> = VecDeque::new();
    for (sp, tp) in src_parts.into_iter().zip(tgt_parts) {
        if !sp.is_empty() {
            queue.push_back((0, 0, sp, tp));
        } else if has_nmbs && !tp.is_empty() {
            empty_src_targets.push(tp);
        }
    }
    let mut repart_seq = 0u64;

    while let Some((depth, seed, sp, tp)) = queue.pop_front() {
        let src_bytes = sp.size_bytes()?;
        if p.materialize_cap != 0 && src_bytes > p.materialize_cap as u64 {
            let (next_seed, children) = repartition_pair(
                depth,
                seed,
                &mut repart_seq,
                p.source_label,
                sp,
                tp,
                p.source_join_col,
                p.target_join_col,
                sink.coll_key.2.as_str(),
                sink.strict_schema.as_ref(),
                &sink.identity_column,
                true,
                p.tgt_spill_dir,
                lease,
            )?;
            for (ss, st) in children {
                if !ss.is_empty() {
                    queue.push_back((depth + 1, next_seed, ss, st));
                } else if has_nmbs && !st.is_empty() {
                    empty_src_targets.push(st);
                }
            }
            continue;
        }

        let (hint, iter) = sp.into_indexed_rows()?;
        let source_map =
            JoinSource::build_indexed("MERGE", p.source_label, p.source_join_col, hint, iter)?;
        let mut matched_indices: HashSet<u64> = HashSet::new();
        let crs = core.crs_context();

        for_each_in_target_partition(tp, |key, seq, body| {
            let row_ctx = MergeRowCtx {
                target_collection: sink.coll_key.2.as_str(),
                source_alias: p.source_alias,
                target_join_col: p.target_join_col,
                clauses: p.clauses,
                strict_schema: &sink.strict_schema,
                identity_column: &sink.identity_column,
                config_key: &sink.coll_key,
                declared_primary_key: p.declared_primary_key,
                total_source_rows: p.total_source_rows,
                crs: &crs,
            };
            let (matched_idx, action) = core.classify_merge_target_row(
                &row_ctx,
                &source_map,
                key,
                &body,
                usize::try_from(seq).unwrap_or(usize::MAX),
            )?;
            if let Some(idx) = matched_idx {
                matched_indices.insert(idx);
            }
            if let Some(act) = action {
                sink.record_merge_target(core, act, &body)?;
            }
            Ok(())
        })?;

        if p.has_not_matched_insert {
            for src_row in source_map.rows() {
                let idx = u64::try_from(src_row.index).unwrap_or(u64::MAX);
                if matched_indices.contains(&idx) {
                    continue;
                }
                if let Some(ins) =
                    classify_merge_insert_row(p.clauses, p.source_alias, &crs, idx, &src_row.doc)?
                {
                    sink.record_merge_insert(ins)?;
                }
            }
        }
    }

    if !nmbs_targets.is_empty() {
        run_nmbs_partition(core, sink, nmbs_targets, &p)?;
    }
    for tp in empty_src_targets {
        run_nmbs_partition(core, sink, tp, &p)?;
    }

    if p.has_not_matched_insert && !null_source.is_empty() {
        let crs = core.crs_context();
        for item in null_source.into_iter()? {
            let (idx, row_bytes) = item?;
            let src_doc = doc_format::decode_document_value(&row_bytes)?;
            if let Some(ins) =
                classify_merge_insert_row(p.clauses, p.source_alias, &crs, idx, &src_doc)?
            {
                sink.record_merge_insert(ins)?;
            }
        }
    }
    Ok(())
}

fn run_nmbs_partition(
    core: &mut CoreLoop,
    sink: &mut ClassifySink<'_>,
    targets: TargetPartition,
    p: &GraceMergeParams<'_>,
) -> crate::Result<()> {
    let crs = core.crs_context();
    for_each_in_target_partition(targets, |key, seq, body| {
        let row_ctx = MergeRowCtx {
            target_collection: sink.coll_key.2.as_str(),
            source_alias: p.source_alias,
            target_join_col: p.target_join_col,
            clauses: p.clauses,
            strict_schema: &sink.strict_schema,
            identity_column: &sink.identity_column,
            config_key: &sink.coll_key,
            declared_primary_key: p.declared_primary_key,
            total_source_rows: p.total_source_rows,
            crs: &crs,
        };
        if let Some(act) = core.classify_merge_target_not_matched_by_source(
            &row_ctx,
            key,
            &body,
            usize::try_from(seq).unwrap_or(usize::MAX),
        )? {
            sink.record_merge_target(core, act, &body)?;
        }
        Ok(())
    })
}
