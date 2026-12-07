// SPDX-License-Identifier: BUSL-1.1

//! Grace-hash join input construction for local scans, inline `ProviderScan`s,
//! and coordinator-spilled `ProviderScan` frame files, plus spill cleanup.

use std::path::{Path, PathBuf};

use nodedb_physical::physical_plan::{
    ANTI_NULL_AWARE_CORRELATED_JOIN, PhysicalPlan, QueryOp, SCALAR_LEFT_JOIN,
};

use super::grace_drive::{GraceJoinMeta, GraceSources};
use super::hash::is_cross_product;
use super::params::HashJoinParams;
use super::row_source::RowSource;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spill::cleanup::remove_join_spill_file;

fn input_row_source(
    mut input: Option<&PhysicalPlan>,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    rls_filters: &[u8],
    scan_filters: &[u8],
) -> Option<RowSource> {
    while let Some(PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner))) = input {
        input = Some(inner);
    }
    match input {
        None => Some(RowSource::LocalScan {
            database_id,
            tenant_id,
            collection: collection.to_string(),
            rls_filters: rls_filters.to_vec(),
            scan_filters: scan_filters.to_vec(),
        }),
        Some(PhysicalPlan::Query(QueryOp::ProviderScan {
            rows,
            filters,
            rls_filters,
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
            spill_path,
            ..
        })) if filters.is_empty()
            && rls_filters.is_empty()
            && projection.is_empty()
            && computed_columns.is_empty()
            && window_functions.is_empty()
            && sort_keys.is_empty()
            && limit.is_none()
            && *offset == 0
            && !*distinct =>
        {
            if let Some(path) = spill_path {
                Some(RowSource::ShuffleStream {
                    path: PathBuf::from(path),
                })
            } else {
                Some(RowSource::MsgpackArray {
                    payload: rows.clone(),
                })
            }
        }
        Some(_) => None,
    }
}

fn build_grace_sources(p: &HashJoinParams<'_>, did: u64) -> Option<GraceSources> {
    let probe = input_row_source(
        p.left_input,
        did,
        p.tid,
        p.left_collection,
        p.left_rls_filters,
        p.left_scan_filters,
    )?;
    let build = input_row_source(
        p.right_input,
        did,
        p.tid,
        p.right_collection,
        p.right_rls_filters,
        p.right_scan_filters,
    )?;
    Some(GraceSources { build, probe })
}

impl CoreLoop {
    /// Attempt streaming grace-hash join execution when both sides are either
    /// local collection scans or bare `ProviderScan`s (inline or spilled), with
    /// no bitmaps and no residual `join_filters`.
    pub(super) fn try_grace_join_for_params(
        &self,
        p: &HashJoinParams<'_>,
        has_join_filters: bool,
        budget: usize,
    ) -> Option<Response> {
        if p.left_bitmap.is_some()
            || p.right_bitmap.is_some()
            || has_join_filters
            || is_cross_product(p.join.join_type)
            || p.join.join_type == SCALAR_LEFT_JOIN
            || p.join.join_type == ANTI_NULL_AWARE_CORRELATED_JOIN
            || p.join.on.is_empty()
        {
            return None;
        }
        let did = p.join.task.request.database_id.as_u64();
        let sources = build_grace_sources(p, did)?;

        let raw_left: Vec<String> = p.join.on.iter().map(|(l, _)| l.clone()).collect();
        let raw_right: Vec<String> = p.join.on.iter().map(|(_, r)| r.clone()).collect();
        let left_resolved = match sources.probe.resolve_keys(&raw_left) {
            Ok(keys) => keys,
            Err(e) => return Some(self.response_error(p.join.task, ErrorCode::from(e))),
        };
        let right_resolved = match sources.build.resolve_keys(&raw_right) {
            Ok(keys) => keys,
            Err(e) => return Some(self.response_error(p.join.task, ErrorCode::from(e))),
        };
        let left_keys: Vec<&str> = left_resolved.iter().map(String::as_str).collect();
        let right_keys: Vec<&str> = right_resolved.iter().map(String::as_str).collect();

        self.try_grace_hash_join_sources(
            &p.join,
            sources,
            GraceJoinMeta {
                left_collection: p.left_collection,
                right_collection: p.right_collection,
                left_alias: p.left_alias,
                right_alias: p.right_alias,
                left_keys: &left_keys,
                right_keys: &right_keys,
            },
            budget,
        )
    }

    /// Unlink any coordinator-spilled `ProviderScan { spill_path: Some(..) }`
    /// files held on `left_input` / `right_input` and release their leases.
    pub(super) fn cleanup_provider_spill_inputs(
        &self,
        left_input: Option<&PhysicalPlan>,
        right_input: Option<&PhysicalPlan>,
    ) {
        for input in [left_input, right_input].into_iter().flatten() {
            cleanup_plan_spill_file(self, input);
        }
    }
}

fn cleanup_plan_spill_file(core: &CoreLoop, mut plan: &PhysicalPlan) {
    while let PhysicalPlan::Query(QueryOp::UnbudgetedScan(inner)) = plan {
        plan = inner;
    }
    if let PhysicalPlan::Query(QueryOp::ProviderScan {
        spill_path: Some(path),
        ..
    }) = plan
    {
        let p = Path::new(path);
        let _ = remove_join_spill_file(p);
        core.spill_quota.release_file_lease(p);
    }
}

#[cfg(test)]
#[path = "grace_provider_tests.rs"]
mod tests;
