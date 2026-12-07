// SPDX-License-Identifier: BUSL-1.1

//! Bridge lowering for `SqlPlan::LateralTopK` and `SqlPlan::LateralLoop`.
//!
//! Both variants embed the outer sub-plan as an `outer_plan: Box<PhysicalPlan>`
//! inside the `QueryOp` so the Data Plane executor can materialise outer rows
//! in-process before iterating over them.

use nodedb_sql::types::{
    DocumentIndexLookupPlan, Filter, LateralOnSubquery, Projection, SortKey, SqlPlan,
};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_physical::physical_plan::{JoinProjection, QueryOp};

use super::convert::ConvertContext;
use super::filter::{serialize_filters, serialize_join_post_filters};
use super::lateral_on::convert_on_subqueries;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// Bundled arguments for [`convert_lateral_top_k`].
pub(super) struct ConvertLateralTopKParams<'a> {
    pub outer: &'a SqlPlan,
    pub outer_alias: Option<&'a str>,
    pub inner_collection: &'a str,
    /// The inner SELECT list. Its evaluated entries run per inner row.
    pub inner_projection: &'a [Projection],
    pub inner_filters: &'a [Filter],
    pub inner_order_by: &'a [SortKey],
    pub inner_limit: usize,
    pub correlation_keys: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [Projection],
    /// The ON predicate over each merged row.
    pub join_filters: &'a [Filter],
    /// The ON subqueries a LEFT join tests per merged row.
    pub on_subqueries: &'a [LateralOnSubquery],
    pub left_join: bool,
    pub temporal: nodedb_sql::temporal::TemporalScope,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

/// Lower `SqlPlan::LateralTopK` to a `QueryOp::LateralTopK` physical task.
pub(super) fn convert_lateral_top_k(
    params: ConvertLateralTopKParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertLateralTopKParams {
        outer,
        outer_alias,
        inner_collection,
        inner_projection,
        inner_filters,
        inner_order_by,
        inner_limit,
        correlation_keys,
        lateral_alias,
        projection,
        join_filters,
        on_subqueries,
        left_join,
        temporal,
        tenant_id,
        ctx,
    } = params;
    let outer_task = single_task(outer, "the outer side", tenant_id, ctx)?;
    let outer_alias_str = outer_row_alias(outer, outer_alias);
    let vshard_id = inner_vshard(ctx, inner_collection);

    let inner_filter_bytes = serialize_filters(inner_filters)?;
    let order_by_spec = sort_keys_to_spec(inner_order_by);
    let inner_computed = serialize_inner_computed(inner_projection)?;
    let join_projection = projection_to_join_projections(projection);
    let inner_coll_qualified =
        nodedb_types::QualifiedCollection::new(ctx.database_id, inner_collection);

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id,
        database_id: ctx.database_id,
        plan: PhysicalPlan::Query(QueryOp::LateralTopK {
            outer_plan: Box::new(outer_task.plan),
            outer_alias: outer_alias_str,
            inner_collection: inner_coll_qualified,
            inner_filters: inner_filter_bytes,
            inner_rls_filters: Vec::new(),
            inner_order_by: order_by_spec,
            inner_limit,
            inner_computed,
            correlation_keys: correlation_keys.to_vec(),
            lateral_alias: lateral_alias.to_string(),
            projection: join_projection,
            join_filters: serialize_join_post_filters(join_filters)?,
            on_subqueries: convert_on_subqueries(on_subqueries, tenant_id, ctx)?,
            left_join,
            inner_system_time: temporal.system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// Bundled arguments for [`convert_lateral_loop`].
pub(super) struct ConvertLateralLoopParams<'a> {
    pub outer: &'a SqlPlan,
    pub outer_alias: Option<&'a str>,
    pub inner: &'a SqlPlan,
    pub correlation_predicates: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [Projection],
    pub outer_row_cap: usize,
    /// The ON predicate over each merged row.
    pub join_filters: &'a [Filter],
    /// The ON subqueries a LEFT join tests per merged row.
    pub on_subqueries: &'a [LateralOnSubquery],
    pub left_join: bool,
    pub tenant_id: TenantId,
    pub ctx: &'a ConvertContext,
}

/// Lower `SqlPlan::LateralLoop` to a `QueryOp::LateralLoop` physical task.
pub(super) fn convert_lateral_loop(
    params: ConvertLateralLoopParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertLateralLoopParams {
        outer,
        outer_alias,
        inner,
        correlation_predicates,
        lateral_alias,
        projection,
        outer_row_cap,
        join_filters,
        on_subqueries,
        left_join,
        tenant_id,
        ctx,
    } = params;
    let outer_task = single_task(outer, "the outer side", tenant_id, ctx)?;
    let outer_alias_str = outer_row_alias(outer, outer_alias);

    let inner_collection =
        collection_name_from_plan(inner).ok_or_else(|| crate::Error::PlanError {
            detail: format!(
                "LATERAL: the inner side lowers to {}, and the join scans its inner side by \
                 collection name; name a stored collection inside LATERAL",
                inner.variant_name()
            ),
        })?;
    let inner_qualified_collection =
        nodedb_types::QualifiedCollection::new(ctx.database_id, &inner_collection);
    let inner_filter_bytes = inner_filters_from_plan(inner)?;
    let inner_system_time = inner_system_time_from_plan(inner)?;
    let inner_read = inner_read_from_plan(inner);
    let inner_computed = serialize_inner_computed(inner_read.projection)?;
    let join_projection = projection_to_join_projections(projection);

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: inner_vshard(ctx, &inner_collection),
        database_id: ctx.database_id,
        plan: PhysicalPlan::Query(QueryOp::LateralLoop {
            outer_plan: Box::new(outer_task.plan),
            outer_alias: outer_alias_str,
            inner_collection: inner_qualified_collection,
            inner_filters: inner_filter_bytes,
            inner_rls_filters: Vec::new(),
            inner_order_by: sort_keys_to_spec(inner_read.sort_keys),
            inner_limit: inner_read.limit.unwrap_or(usize::MAX),
            inner_computed,
            correlation_predicates: correlation_predicates.to_vec(),
            lateral_alias: lateral_alias.to_string(),
            projection: join_projection,
            join_filters: serialize_join_post_filters(join_filters)?,
            on_subqueries: convert_on_subqueries(on_subqueries, tenant_id, ctx)?,
            left_join,
            outer_row_cap,
            inner_system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

/// The qualifier the executor gives the outer row's fields in each merged
/// row, and strips from an outer column reference.
///
/// A single relation's rows key their fields bare, so the merged row
/// qualifies them by its alias or collection name. A merged outer side, such
/// as a join or another LATERAL join, keys each field `qualifier.column`
/// already. It names no alias and no collection, so the qualifier is empty
/// and every outer key stays as the outer row holds it.
fn outer_row_alias(outer: &SqlPlan, outer_alias: Option<&str>) -> String {
    match outer_alias {
        Some(alias) => alias.to_string(),
        None => collection_name_from_plan(outer).unwrap_or_default(),
    }
}

/// The vShard a LATERAL task runs on: the one that owns its inner
/// collection. The Data Plane scans the inner side on the core it runs on,
/// and the coordinator materializes the outer side into rows first.
fn inner_vshard(ctx: &ConvertContext, inner_collection: &str) -> nodedb_types::id::VShardId {
    nodedb_types::CollectionKey::from_bare(ctx.database_id, inner_collection).vshard()
}

/// The one task a plan the LATERAL join runs in process lowers to. `side`
/// names the plan in the error, such as the outer side or an ON subquery.
///
/// The Data Plane runs the plan in process on one core. A body of several
/// tasks, such as a set operation, has no one plan to run. Taking its first
/// task drops the rows of every other branch.
pub(super) fn single_task(
    plan: &SqlPlan,
    side: &str,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<PhysicalTask> {
    let mut tasks = super::convert::convert_one(plan, tenant_id, ctx)?;
    match (tasks.len(), tasks.pop()) {
        (1, Some(task)) => Ok(task),
        (count, _) => Err(crate::Error::PlanError {
            detail: format!(
                "LATERAL: {side} lowers to {count} physical tasks, and the join runs \
                 exactly one; move the set operation out of {side}"
            ),
        }),
    }
}

/// Extract the collection name from a scan-like SqlPlan.
///
/// Used for the inner side's name, so a plan with no such name is an error
/// there and an empty fallback name is never scanned.
pub(super) fn collection_name_from_plan(plan: &SqlPlan) -> Option<String> {
    match plan {
        SqlPlan::Scan { collection, .. }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { collection, .. })
        | SqlPlan::PointGet { collection, .. } => Some(collection.clone()),
        _ => None,
    }
}

/// Extract base filters from a scan-like SqlPlan.
fn inner_filters_from_plan(plan: &SqlPlan) -> crate::Result<Vec<u8>> {
    match plan {
        SqlPlan::Scan { filters, .. }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { filters, .. }) => {
            serialize_filters(filters)
        }
        _ => Ok(Vec::new()),
    }
}

/// The system time a loop's inner scan reads at. A plan that carries no
/// temporal scope cannot read the statement's cut, so it is refused.
fn inner_system_time_from_plan(plan: &SqlPlan) -> crate::Result<nodedb_types::SystemTimeScope> {
    match plan {
        SqlPlan::Scan { temporal, .. }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { temporal, .. }) => {
            Ok(temporal.system_time)
        }
        other => Err(crate::Error::PlanError {
            detail: format!(
                "LATERAL: the inner side lowers to {}, which carries no system time; name a \
                 stored collection inside LATERAL",
                other.variant_name()
            ),
        }),
    }
}

/// What a loop's inner scan takes from its inner plan beyond its filters.
struct InnerRead<'a> {
    projection: &'a [Projection],
    sort_keys: &'a [SortKey],
    limit: Option<usize>,
}

/// The SELECT list, ORDER BY and LIMIT of a loop's inner plan. A point read
/// or an index lookup carries no ORDER BY of its own.
fn inner_read_from_plan(plan: &SqlPlan) -> InnerRead<'_> {
    if let SqlPlan::Scan {
        projection,
        sort_keys,
        limit,
        ..
    }
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
        projection,
        sort_keys,
        limit,
        ..
    }) = plan
    {
        return InnerRead {
            projection,
            sort_keys,
            limit: *limit,
        };
    }
    if let SqlPlan::PointGet { projection, .. } = plan {
        return InnerRead {
            projection,
            sort_keys: &[],
            limit: None,
        };
    }
    // `inner_system_time_from_plan` refuses every other inner plan first.
    InnerRead {
        projection: &[],
        sort_keys: &[],
        limit: None,
    }
}

/// The evaluated entries of a LATERAL inner SELECT list as msgpack
/// `Vec<ComputedColumn>`, empty when it has none.
///
/// An inner column is unqualified and an outer column keeps its qualifier.
/// The executor evaluates each entry over the inner fields under their own
/// names and the outer fields under the outer alias, so qualified naming
/// reads both.
fn serialize_inner_computed(projection: &[Projection]) -> crate::Result<Vec<u8>> {
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> = projection
        .iter()
        .filter_map(|entry| match entry {
            Projection::Computed { expr, alias }
                if !matches!(expr, nodedb_sql::types::SqlExpr::Column { .. }) =>
            {
                Some(crate::bridge::expr_eval::ComputedColumn {
                    alias: alias.clone(),
                    expr: super::expr::sql_expr_to_bridge_expr_qualified(expr),
                })
            }
            Projection::Computed { .. }
            | Projection::CpComputed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => None,
        })
        .collect();
    if computed.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::to_msgpack_vec(&computed).map_err(|e| crate::Error::Internal {
        detail: format!("serialize LATERAL inner computed columns: {e}"),
    })
}

/// Convert `SortKey` list to its physical form.
///
/// Every key is carried, including computed ones: the scan evaluates the
/// expression per row, so dropping a non-column key here returns the lateral
/// side unordered.
///
/// An inner column is unqualified and an outer column keeps its qualifier.
/// The executor binds each outer column to the outer row's value before the
/// inner scan sorts, so a key over an outer column reads that row.
fn sort_keys_to_spec(keys: &[SortKey]) -> Vec<SortKeySpec> {
    keys.iter()
        .map(|key| SortKeySpec {
            expr: super::expr::sql_expr_to_bridge_expr_qualified(&key.expr),
            ascending: key.ascending,
            nulls_first: key.nulls_first,
        })
        .collect()
}

/// Convert `Projection` list to `JoinProjection` list. An empty list keeps
/// every key of the merged row.
///
/// A star (`*` or `t.*`) needs whole sides, so a projection with one keeps
/// every key. The response shaper then picks the star's columns and the
/// named entries from the full merged row. A renamed column passes through
/// under its source key, which the shaper reads it by.
fn projection_to_join_projections(projection: &[Projection]) -> Vec<JoinProjection> {
    if projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
    {
        return Vec::new();
    }
    let pass_through = |name: &str| JoinProjection {
        source: name.to_string(),
        output: name.to_string(),
    };
    let mut specs = Vec::with_capacity(projection.len());
    for p in projection {
        match p {
            Projection::Column(name) => specs.push(pass_through(name)),
            Projection::Computed {
                expr: nodedb_sql::types::SqlExpr::Column { table, name },
                ..
            } => specs.push(pass_through(&nodedb_sql::planner::qualified_name(
                table.as_deref(),
                name,
            ))),
            Projection::Computed { alias, .. } => specs.push(pass_through(alias)),
            // The Control Plane evaluates the entry over the lateral row, so
            // every base column it reads passes through under its own name.
            Projection::CpComputed { expr, .. } => {
                for column in nodedb_sql::types::plan::referenced_columns(expr) {
                    if !specs
                        .iter()
                        .any(|spec: &JoinProjection| spec.source == column)
                    {
                        specs.push(pass_through(&column));
                    }
                }
            }
            Projection::Star | Projection::QualifiedStar(_) => {}
        }
    }
    specs
}

#[cfg(test)]
mod tests {
    use nodedb_sql::temporal::TemporalScope;
    use nodedb_sql::types::{EngineType, SqlValue};
    use nodedb_types::SystemTimeScope;

    use super::*;

    /// A loop's inner scan reads the statement's system time.
    #[test]
    fn a_loop_inner_scan_gives_its_system_time() {
        let scope = SystemTimeScope::AsOf(5);
        let inner = SqlPlan::Scan {
            collection: "inner".to_string(),
            alias: None,
            engine: EngineType::DocumentSchemaless,
            filters: Vec::new(),
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope {
                system_time: scope,
                ..TemporalScope::default()
            },
        };
        assert_eq!(inner_system_time_from_plan(&inner).ok(), Some(scope));
    }

    /// A plan with no temporal scope cannot read the cut, so it is refused
    /// and never reads the current state.
    #[test]
    fn a_plan_with_no_system_time_is_refused() {
        let inner = SqlPlan::ConstantResult {
            columns: vec!["x".to_string()],
            values: vec![SqlValue::Int(1)],
            cast_types: vec![None],
            volatile: false,
        };
        assert!(matches!(
            inner_system_time_from_plan(&inner),
            Err(crate::Error::PlanError { .. })
        ));
    }
}
