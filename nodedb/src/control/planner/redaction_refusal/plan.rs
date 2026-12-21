// SPDX-License-Identifier: BUSL-1.1

//! Fail-closed refusal of plans whose results column redaction cannot cover.
//!
//! Column redaction is applied to the decoded result rows in the Control Plane
//! (see `server::response_shape`), which works for anything that returns the
//! stored columns themselves. Two plan shapes return something else:
//!
//! - An **aggregate** returns a scalar computed in the Data Plane over the
//!   unredacted stored values. The disclosure has already happened by the time
//!   a mask could be applied to the scalar.
//! - A **graph traversal or pattern match** returns topology — node ids and
//!   edge labels — with no columns for a rule to rewrite.
//!
//! Neither can be masked, so both are refused while a rule exists for the
//! requester's roles, per column and per collection. This runs in the Control
//! Plane before dispatch, next to `rls_injection::inject_rls`, which resolves
//! the same two shapes the same way.

use nodedb_physical::physical_plan::{QueryOp, TimeseriesOp, VectorOp};
use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::redaction::RedactionStore;
use crate::types::TenantId;

use super::aggregate::{
    refuse_aggregates, refuse_facet_fields, refuse_input_aggregates, refuse_timeseries_aggregates,
};
use super::graph::{refuse_graph_op, refuse_match_scoped};
use super::lookup::RefusalCtx;
use super::text::refuse_text_op;

/// Refuse `plan` when it reads something a redaction policy protects but the
/// result-path masking hook cannot rewrite.
///
/// Returns `Err(crate::Error::RejectedAuthz)`, which clients see as `42501`.
pub fn refuse_unredactable_plan(
    plan: &PhysicalPlan,
    tenant_id: TenantId,
    database_id: nodedb_types::DatabaseId,
    auth: &AuthContext,
    store: &RedactionStore,
) -> crate::Result<()> {
    // A policy is keyed on a role. An identity holding none can match no
    // policy, so nothing about this plan is unredactable.
    if auth.roles.is_empty() {
        return Ok(());
    }
    let ctx = RefusalCtx {
        store,
        tenant_id: tenant_id.as_u64(),
        roles: &auth.roles,
        database_id,
    };
    walk(plan, &ctx)
}

/// Refuse a graph traversal of `collection` that column redaction cannot cover.
///
/// The `GRAPH TRAVERSE` / `NEIGHBORS` / `PATH` / `SUBGRAPH` DDL family reaches
/// the Data Plane through a broadcast that never builds a single dispatch plan
/// for this pass to inspect, so its shared authorization seam names the
/// collection directly — exactly as it does for the RLS refusal beside it.
pub fn refuse_unredactable_graph_collection(
    collection: &str,
    database_id: nodedb_types::DatabaseId,
    tenant_id: TenantId,
    auth: &AuthContext,
    store: &RedactionStore,
) -> crate::Result<()> {
    if auth.roles.is_empty() {
        return Ok(());
    }
    super::graph::refuse_traversal(
        &RefusalCtx {
            store,
            tenant_id: tenant_id.as_u64(),
            roles: &auth.roles,
            database_id,
        },
        &nodedb_types::QualifiedCollection::new(database_id, collection),
    )
}

/// Refuse a serialized MATCH pattern that column redaction cannot cover.
///
/// The SQL `MATCH` path dispatches its query bytes directly — broadcast to
/// every core, or scattered across owners — instead of handing a plan node to
/// a single dispatch seam, so it has no [`PhysicalPlan`] to pass to
/// [`refuse_unredactable_plan`]. The identical refusal is applied to the
/// query itself here, before either dispatch shape runs.
pub fn refuse_unredactable_graph_match(
    query: &[u8],
    tenant_id: TenantId,
    database_id: nodedb_types::DatabaseId,
    auth: &AuthContext,
    store: &RedactionStore,
) -> crate::Result<()> {
    if auth.roles.is_empty() {
        return Ok(());
    }
    super::graph::refuse_match(
        &RefusalCtx {
            store,
            tenant_id: tenant_id.as_u64(),
            roles: &auth.roles,
            database_id,
        },
        query,
    )
}

/// Refuse a MATCH already parsed into its `collection` scope, without
/// re-decoding a serialized query the caller already holds unpacked.
///
/// Identical fail-closed behavior to [`refuse_unredactable_graph_match`]: a
/// caller that already has the parsed `MatchQuery` (rather than only its
/// encoded bytes) uses this to skip the decode round-trip.
pub fn refuse_unredactable_graph_match_scoped(
    collection: Option<&str>,
    tenant_id: TenantId,
    database_id: nodedb_types::DatabaseId,
    auth: &AuthContext,
    store: &RedactionStore,
) -> crate::Result<()> {
    if auth.roles.is_empty() {
        return Ok(());
    }
    refuse_match_scoped(
        &RefusalCtx {
            store,
            tenant_id: tenant_id.as_u64(),
            roles: &auth.roles,
            database_id,
        },
        collection,
    )
}

/// Refuse any plan in `tasks`, each under its own task's tenant.
///
/// The task-slice twin of [`refuse_unredactable_plan`], mirroring
/// `rls_injection::inject_rls`.
pub fn refuse_unredactable_tasks(
    tasks: &[PhysicalTask],
    auth: &AuthContext,
    store: &RedactionStore,
) -> crate::Result<()> {
    for task in tasks {
        refuse_unredactable_plan(&task.plan, task.tenant_id, task.database_id, auth, store)?;
    }
    Ok(())
}

/// Walk one plan, refusing at the first unredactable read.
///
/// Exhaustive over [`PhysicalPlan`] so a new engine forces a decision here.
fn walk(plan: &PhysicalPlan, ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    match plan {
        PhysicalPlan::Query(op) => walk_query(op, ctx),
        // A graph op embeds no sub-plan: it is refused, or not, on its own.
        PhysicalPlan::Graph(op) => refuse_graph_op(op, ctx),
        // A vector search can carry a resolved sub-plan as its prefilter; the
        // rows it produces come from that plan, so it is walked like any other
        // embedded child.
        PhysicalPlan::Vector(VectorOp::Search {
            inline_prefilter_plan: Some(child),
            ..
        }) => walk(child, ctx),
        // A text match or score is computed over the stored text.
        PhysicalPlan::Text(op) => refuse_text_op(op, ctx),
        // A grouped timeseries scan aggregates the stored values.
        PhysicalPlan::Timeseries(TimeseriesOp::Scan {
            collection,
            aggregates,
            ..
        }) => refuse_timeseries_aggregates(ctx, collection, aggregates),
        // An orchestrated write copies its source's values past the masking
        // hook. A query source is walked too, since it can aggregate.
        PhysicalPlan::Document(op) => match super::orchestrated::orchestrated_source(op) {
            Some((statement, source)) => {
                super::orchestrated::refuse_redacted_source(ctx, statement, source)?;
                match source.query_plan() {
                    Some(child) => walk(child, ctx),
                    None => Ok(()),
                }
            }
            None => Ok(()),
        },
        // Every remaining op returns stored columns (which the result-path
        // hook masks), a write acknowledgement, or maintenance metadata — and
        // none of them embeds a sub-plan. The inner wildcards keep this arm
        // total over each engine's own operations while the outer match stays
        // exhaustive over `PhysicalPlan`.
        PhysicalPlan::Vector(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => Ok(()),
    }
}

/// Walk one relational op, refusing its own aggregates and then its children.
///
/// Exhaustive over [`QueryOp`] so a new relational op forces a decision about
/// both halves: whether it aggregates, and whether it carries a sub-plan that
/// an aggregate could hide under.
fn walk_query(op: &QueryOp, ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    match op {
        QueryOp::Exchange(exchange) => walk(&exchange.child, ctx),
        QueryOp::UnbudgetedScan(inner) => walk(inner, ctx),

        QueryOp::PostProcess { input, .. } => walk(input, ctx),

        QueryOp::SetOp { inputs, .. } => inputs.iter().try_for_each(|input| walk(input, ctx)),

        QueryOp::Aggregate {
            collection,
            input,
            aggregates,
            sub_aggregates,
            ..
        } => {
            // A named collection resolves both aggregate lists. An
            // aggregate over an input with no collection of its own resolves
            // them against what the input scans.
            refuse_aggregates(ctx, collection, aggregates)?;
            refuse_aggregates(ctx, collection, sub_aggregates)?;
            match input {
                Some(child) => {
                    if collection.as_str().is_empty() {
                        refuse_input_aggregates(ctx, child, aggregates)?;
                        refuse_input_aggregates(ctx, child, sub_aggregates)?;
                    }
                    walk(child, ctx)
                }
                None => Ok(()),
            }
        }

        QueryOp::PartialAggregate {
            collection,
            aggregates,
            ..
        } => refuse_aggregates(ctx, collection, aggregates),

        QueryOp::PartialAggregateState {
            collection,
            input,
            aggregates,
            ..
        } => {
            refuse_aggregates(ctx, collection, aggregates)?;
            match input {
                Some(child) => walk(child, ctx),
                None => Ok(()),
            }
        }

        // A join aggregates nothing itself. An aggregate over a join is an
        // input-sourced `Aggregate`, refused by its own arm.
        QueryOp::HashJoin {
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            ..
        } => {
            for child in [left_input, right_input, left_bitmap, right_bitmap]
                .into_iter()
                .flatten()
            {
                walk(child, ctx)?;
            }
            Ok(())
        }

        QueryOp::FacetCounts {
            collection, fields, ..
        } => refuse_facet_fields(ctx, collection, fields),

        QueryOp::LateralTopK {
            outer_plan,
            on_subqueries,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            on_subqueries,
            ..
        } => {
            walk(outer_plan, ctx)?;
            for on in on_subqueries {
                walk(&on.plan, ctx)?;
            }
            Ok(())
        }

        // The shuffle consumers merge partial state staged on this node by
        // producer plans (`PartialAggregateState` for the aggregate side,
        // per-side scans for the join side). Every producer went through this
        // pass on the Control Plane that dispatched it, so a consumer for a
        // redacted aggregate is never reached — and the staged frame files name
        // no collection to key a second check on.
        QueryOp::ShuffleAggregateConsume { .. } | QueryOp::ShuffleJoinConsume { .. } => Ok(()),

        // No aggregate, no embedded sub-plan: these return stored columns that
        // the result-path masking hook rewrites (a named `ProviderScan` reads
        // a continuous aggregate or catalog relation the hook keys rules on
        // by name; an unnamed one returns constant rows; the recursive and
        // non-hash join ops scan their named collections), so there is
        // nothing unredactable to refuse.
        QueryOp::ProviderScan { .. }
        | QueryOp::NestedLoopJoin { .. }
        | QueryOp::SortMergeJoin { .. }
        | QueryOp::RecursiveScan { .. }
        | QueryOp::RecursiveValue { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
