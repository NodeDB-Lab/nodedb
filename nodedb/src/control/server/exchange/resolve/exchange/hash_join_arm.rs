// SPDX-License-Identifier: BUSL-1.1

//! `HashJoin` exchange resolution: resolve `Broadcast` children embedded in
//! `left_input` / `right_input`, and cross-node build-side gather.

use std::sync::Arc;

use nodedb_physical::physical_plan::{
    ANTI_NULL_AWARE_CORRELATED_JOIN, PhysicalPlan, QueryOp, SCALAR_LEFT_JOIN, SideRows,
};
use nodedb_types::{CollectionKey, QualifiedCollection};

use crate::control::server::exchange::full_scan::ScanSide;
use crate::control::server::exchange::gather_spill::PlanSpillGuard;
use crate::control::server::exchange::resolve::capture::DistributedReadCapture;
use crate::control::server::exchange::resolve::join_input::{
    JoinInputSpill, gather_join_build_side, resolve_join_input,
};
use crate::control::state::SharedState;

use super::entry::Resolved;
use crate::control::server::exchange::read_scope::ReadScope;

fn hash_join_executes_locally(
    state: &SharedState,
    ctx: ReadScope<'_>,
    left_collection: &str,
) -> crate::Result<bool> {
    if !ctx.allow_local_spill {
        return Ok(false);
    }
    if state.cluster_routing.is_none() {
        return Ok(true);
    }
    let vshard = if left_collection.is_empty() {
        CollectionKey::from_bare(ctx.database_id, "").vshard()
    } else {
        let qc = QualifiedCollection::from_stored(ctx.database_id, left_collection.to_string())?;
        CollectionKey::from_qualified(ctx.database_id, &qc)?.vshard()
    };
    Ok(matches!(
        crate::control::gateway::live_leaders::resolve_live_decision(state, vshard.as_u32()),
        crate::control::gateway::RouteDecision::Local
    ))
}

fn join_type_is_grace_eligible(join_type: &str) -> bool {
    let lower = join_type.to_ascii_lowercase();
    !matches!(lower.as_str(), "cross" | "scalar_cross" | "keyless")
        && join_type != SCALAR_LEFT_JOIN
        && join_type != ANTI_NULL_AWARE_CORRELATED_JOIN
}

/// Fields of a `QueryOp::HashJoin` plan node, carried through resolution as
/// one value instead of as individually threaded arguments.
pub(super) struct HashJoinFields {
    pub left_collection: String,
    pub right_collection: String,
    pub left_alias: Option<String>,
    pub right_alias: Option<String>,
    pub on: Vec<(String, String)>,
    pub join_type: String,
    pub limit: usize,
    pub projection: Vec<nodedb_physical::physical_plan::JoinProjection>,
    pub computed_projection: Vec<u8>,
    pub join_filters: Vec<u8>,
    pub post_filters: Vec<u8>,
    pub left_input: Option<Box<PhysicalPlan>>,
    pub right_input: Option<Box<PhysicalPlan>>,
    pub left_bitmap: Option<Box<PhysicalPlan>>,
    pub right_bitmap: Option<Box<PhysicalPlan>>,
    pub left_rls_filters: Vec<u8>,
    pub right_rls_filters: Vec<u8>,
    pub left_scan_filters: Vec<u8>,
    pub right_scan_filters: Vec<u8>,
    pub left_rows: SideRows,
    pub right_rows: SideRows,
}

/// Resolve a `QueryOp::HashJoin` node: resolve `Broadcast` children embedded
/// in `left_input` / `right_input`, then cross-node gather the build side.
pub(super) async fn resolve_hash_join(
    state: &SharedState,
    ctx: ReadScope<'_>,
    captures: &mut Vec<DistributedReadCapture>,
    fields: HashJoinFields,
) -> crate::Result<Resolved> {
    let HashJoinFields {
        left_collection,
        right_collection,
        left_alias,
        right_alias,
        on,
        join_type,
        limit,
        projection,
        computed_projection,
        join_filters,
        post_filters,
        left_input,
        mut right_input,
        left_bitmap,
        right_bitmap,
        mut left_rls_filters,
        right_rls_filters,
        mut left_scan_filters,
        right_scan_filters,
        left_rows,
        right_rows,
    } = fields;

    let grace_eligible = left_bitmap.is_none()
        && right_bitmap.is_none()
        && join_filters.is_empty()
        && join_type_is_grace_eligible(&join_type)
        && !on.is_empty();
    let allow_spill = grace_eligible && hash_join_executes_locally(state, ctx, &left_collection)?;
    let spill = JoinInputSpill {
        grace_eligible,
        allow_spill,
        rekey_merged: false,
    };

    let mut spill_guard = PlanSpillGuard::new(Arc::clone(&state.spill_quota));

    let left_spill = JoinInputSpill {
        rekey_merged: left_rows == SideRows::Derived,
        ..spill
    };
    let mut left_input = resolve_join_input(state, ctx, left_input, captures, left_spill).await?;
    if let Some(plan) = left_input.as_deref() {
        spill_guard.collect_from_plan(plan);
    }

    let right_spill = JoinInputSpill {
        rekey_merged: right_rows == SideRows::Derived,
        ..spill
    };
    right_input = resolve_join_input(state, ctx, right_input, captures, right_spill).await?;
    if let Some(plan) = right_input.as_deref() {
        spill_guard.collect_from_plan(plan);
    }

    if left_input.is_none() {
        left_input = super::txn_source_arm::txn_join_side(
            state,
            ctx,
            captures,
            ScanSide::join_side(&left_collection, &left_rls_filters, &left_scan_filters),
            spill,
        )
        .await?;
        if let Some(plan) = left_input.as_deref() {
            spill_guard.collect_from_plan(plan);
        }
        if left_input.is_some() {
            left_rls_filters.clear();
            left_scan_filters.clear();
        }
    }

    if right_input.is_none() && !right_collection.is_empty() {
        let right = gather_join_build_side(
            state,
            ctx,
            ScanSide::join_side(&right_collection, &right_rls_filters, &right_scan_filters),
            captures,
            spill,
        )
        .await?;
        spill_guard.collect_from_plan(&right);
        right_input = Some(right);
    }

    let left_coll = QualifiedCollection::from_stored(ctx.database_id, left_collection)?;
    let right_coll = QualifiedCollection::from_stored(ctx.database_id, right_collection)?;
    spill_guard.disarm();

    Ok(Resolved::Plan(
        Box::new(PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: left_coll,
            right_collection: right_coll,
            left_alias,
            right_alias,
            on,
            join_type,
            limit,
            projection,
            computed_projection,
            join_filters,
            post_filters,
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            left_rls_filters,
            right_rls_filters,
            left_scan_filters,
            right_scan_filters,
            left_rows,
            right_rows,
        })),
        Vec::new(),
    ))
}
