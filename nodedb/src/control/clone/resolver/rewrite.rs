// SPDX-License-Identifier: BUSL-1.1

//! Plan rewriting from a target-database read into the equivalent source-database
//! read at the effective source LSN.

use nodedb_types::DatabaseId;
use nodedb_types::QualifiedCollection;
use nodedb_types::TenantId;

use crate::control::state::SharedState;
use nodedb_physical::physical_plan::{ExchangeOp, PhysicalPlan, QueryOp};
use nodedb_types::SystemTimeScope;

use super::refusal::{SourceRewrite, plan_reads_cloned_collection, refuse_clone_read_shape};
use super::rewrite_engine::{rewrite_columnar, rewrite_document, rewrite_kv, rewrite_timeseries};

/// Compute the source-side system-time selection for a clone scan rewrite.
///
/// Snapshot clones read the source at a fixed point-in-time (`effective_ms`):
/// the plan's own point-in-time cut when it is at or before `effective_ms`,
/// else an `AsOf` at `effective_ms`. A clone with no ceiling keeps the plan's
/// selection. `AllVersions` (audit log) does not compose with a
/// snapshot clone — the request is rejected with a typed error rather than
/// silently picking an arbitrary snapshot.
fn rewrite_system_time(
    effective_ms: Option<i64>,
    plan_scope: SystemTimeScope,
) -> crate::Result<SystemTimeScope> {
    if matches!(plan_scope, SystemTimeScope::AllVersions) {
        return Err(crate::Error::PlanError {
            detail: "AS OF SYSTEM TIME NULL (all-versions) cannot be read through a \
                     snapshot clone; query the source database directly"
                .into(),
        });
    }
    let Some(ms) = effective_ms else {
        return Ok(plan_scope);
    };
    // A plan cut at or before the clone's source time is the stricter cut,
    // and a pinned cut keeps the statement's one read cut. Both cuts compare
    // as ordinals: `AsOf(ms)` reads at the last ordinal of `ms`.
    let ceiling = nodedb_types::ms_to_ordinal_upper(ms);
    match plan_scope {
        SystemTimeScope::AsOf(_)
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. }
            if plan_scope
                .as_of_ordinal()
                .is_some_and(|plan_ordinal| plan_ordinal <= ceiling) =>
        {
            Ok(plan_scope)
        }
        SystemTimeScope::Current
        | SystemTimeScope::AsOf(_)
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. }
        | SystemTimeScope::AllVersions => Ok(SystemTimeScope::AsOf(ms)),
    }
}

/// Per-call inputs for [`rewrite_plan_for_source`].
///
/// Bundled into a struct so the function stays under the clippy
/// `too_many_arguments` cap as snapshot-isolation knobs are added.
pub struct RewriteForSourceParams<'a> {
    pub plan: &'a PhysicalPlan,
    pub target_db_id: DatabaseId,
    pub source_db_id: DatabaseId,
    pub tenant_id: TenantId,
    pub target_coll: &'a str,
    pub source_coll: &'a str,
    /// Effective source system-time-ms for `AS OF` rewrites (Document /
    /// Columnar / Timeseries scans).  `None` leaves any pre-existing
    /// `system_as_of_ms` on the plan untouched.
    pub effective_source_ms: Option<i64>,
    /// Source surrogate high-water captured at clone-create time.
    /// Threaded into rewritten KV plans so the source-side scan/get
    /// filters out bindings allocated AFTER the clone's AS-OF
    /// (snapshot isolation for the lazy KV read path).
    pub kv_surrogate_ceiling: Option<u32>,
    pub state: &'a SharedState,
}

/// Rewrite a `PhysicalPlan` to target the source database and collection at
/// the effective source LSN.
///
/// `state` resolves the source surrogate for `DocumentOp::PointGet` rewrites —
/// the target surrogate is not valid in the source database, so the lookup runs
/// read-only against the source-qualified collection.
///
/// A read that names the cloned collection but has no rewrite is refused with a
/// typed error; see [`SourceRewrite`].
pub async fn rewrite_plan_for_source(
    params: RewriteForSourceParams<'_>,
) -> crate::Result<SourceRewrite> {
    let RewriteForSourceParams {
        plan,
        target_db_id,
        source_db_id,
        tenant_id,
        target_coll,
        source_coll,
        effective_source_ms,
        kv_surrogate_ceiling,
        state,
    } = params;
    let ctx = RewriteCtx {
        source_db_id,
        tenant_id,
        target_coll,
        source_coll,
        target_qualified: QualifiedCollection::new(target_db_id, target_coll),
        source_qualified: QualifiedCollection::new(source_db_id, source_coll),
        effective_source_ms,
        kv_surrogate_ceiling,
        state,
    };
    rewrite(plan, &ctx).await
}

/// The inputs every rewrite stage shares.
pub(super) struct RewriteCtx<'a> {
    pub source_db_id: DatabaseId,
    pub tenant_id: TenantId,
    pub target_coll: &'a str,
    pub source_coll: &'a str,
    pub target_qualified: QualifiedCollection,
    pub source_qualified: QualifiedCollection,
    pub effective_source_ms: Option<i64>,
    pub kv_surrogate_ceiling: Option<u32>,
    pub state: &'a SharedState,
}

impl RewriteCtx<'_> {
    /// Whether `collection` is the cloned collection.
    pub(super) fn is_target(&self, collection: &QualifiedCollection) -> bool {
        collection == &self.target_qualified
    }

    /// The source-side system-time selection for a plan's own selection.
    pub(super) fn system_time(
        &self,
        plan_scope: SystemTimeScope,
    ) -> crate::Result<SystemTimeScope> {
        rewrite_system_time(self.effective_source_ms, plan_scope)
    }
}

/// Rewrite one plan node through the stage for its plan family.
async fn rewrite(plan: &PhysicalPlan, ctx: &RewriteCtx<'_>) -> crate::Result<SourceRewrite> {
    match plan {
        PhysicalPlan::Query(op) => rewrite_query(plan, op, ctx).await,
        PhysicalPlan::Document(op) => rewrite_document(plan, op, ctx).await,
        PhysicalPlan::Kv(op) => rewrite_kv(plan, op, ctx),
        PhysicalPlan::Columnar(op) => rewrite_columnar(plan, op, ctx),
        PhysicalPlan::Timeseries(op) => rewrite_timeseries(plan, op, ctx),
        // No proven rewrite for these families. Every top-level variant is
        // enumerated so a new engine forces a decision here.
        PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => refuse_or_skip(plan, ctx),
    }
}

/// The default for a plan with no rewrite. A read that names the cloned
/// collection (aggregates, joins, vector/text/graph/spatial searches) is
/// refused. Everything else passes through untouched.
pub(super) fn refuse_or_skip(
    plan: &PhysicalPlan,
    ctx: &RewriteCtx<'_>,
) -> crate::Result<SourceRewrite> {
    if plan_reads_cloned_collection(plan, ctx.target_qualified.as_str()) {
        return Err(refuse_clone_read_shape(plan, ctx.target_coll));
    }
    Ok(SourceRewrite::NoSourceTask)
}

/// Put a rewritten child back under the wrapper node it came from.
fn rewrap(
    rewritten: SourceRewrite,
    wrap: impl FnOnce(Box<PhysicalPlan>) -> PhysicalPlan,
) -> SourceRewrite {
    match rewritten {
        SourceRewrite::Task(child) => SourceRewrite::task(wrap(child)),
        SourceRewrite::NoSourceTask => SourceRewrite::NoSourceTask,
    }
}

/// Query plans. The structural wrappers recurse into their inputs. Every
/// other query op takes the default.
async fn rewrite_query(
    plan: &PhysicalPlan,
    op: &QueryOp,
    ctx: &RewriteCtx<'_>,
) -> crate::Result<SourceRewrite> {
    match op {
        // The converter wraps every sharded read in `Exchange{Gather}` /
        // `PostProcess`. Recursing and re-wrapping with the same mode makes
        // the source-side task fan and gather exactly like the target-side
        // one.
        QueryOp::Exchange(exchange) => {
            let rewritten = Box::pin(rewrite(&exchange.child, ctx)).await?;
            Ok(rewrap(rewritten, |child| {
                PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                    child,
                    mode: exchange.mode.clone(),
                }))
            }))
        }
        QueryOp::PostProcess {
            input,
            input_rows,
            filters,
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            limit,
            offset,
            distinct,
        } => {
            let rewritten = Box::pin(rewrite(input, ctx)).await?;
            Ok(rewrap(rewritten, |child| {
                PhysicalPlan::Query(QueryOp::PostProcess {
                    input: child,
                    input_rows: *input_rows,
                    filters: filters.clone(),
                    projection: projection.clone(),
                    computed_columns: computed_columns.clone(),
                    window_functions: window_functions.clone(),
                    sort_keys: sort_keys.clone(),
                    limit: *limit,
                    offset: *offset,
                    distinct: *distinct,
                })
            }))
        }
        // A set operation never reaches here with a clone branch: the clone
        // read reads each such branch on its own first (`clone_read::set_op`).
        _ => refuse_or_skip(plan, ctx),
    }
}

#[cfg(test)]
#[path = "rewrite_tests.rs"]
mod tests;
