// SPDX-License-Identifier: Apache-2.0

//! LATERAL join planning: classify correlation shape and emit the appropriate
//! `SqlPlan::LateralTopK`, `SqlPlan::LateralLoop` or hash join body.

use sqlparser::ast;

use super::correlation::analyse_lateral_where;
use super::inner_order::inner_order_by;
use super::inner_projection::{evaluated_reads_outer, inner_projection};
use super::outer_clauses::{LateralBody, LateralHashJoin};
use super::subquery::{
    extract_inner_alias, extract_inner_collection, inner_non_correlated_filters, limit_from_query,
    reject_lateral_offset,
};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::temporal::{TemporalScope, ValidTime};
use crate::types::*;
use nodedb_types::SystemTimeScope;

/// The maximum outer-row count allowed for `LateralLoop` queries.
pub const LATERAL_LOOP_CAP: usize = 100_000;

/// Parameters for [`plan_lateral_join`].
pub struct LateralJoinArgs<'a> {
    /// Plan for the driving (outer) side.
    pub outer_plan: SqlPlan,
    /// Alias or name of the outer table for correlation detection.
    pub outer_alias: Option<String>,
    /// The LATERAL inner subquery.
    pub subquery: &'a ast::Query,
    /// Alias given to the LATERAL in the SQL (e.g. `x` in `LATERAL (...) x`).
    pub lateral_alias: &'a str,
    /// True when the enclosing join is LEFT JOIN LATERAL (outer rows
    /// preserved when inner produces no rows).
    pub left_join: bool,
    /// SELECT list projection to apply after the lateral.
    pub outer_projection: Vec<Projection>,
    /// The enclosing query's column namespace. The inner body nests inside it
    /// so a correlated reference to an outer relation resolves.
    pub outer_scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: TemporalScope,
}

/// Plan a LATERAL subquery join.
///
/// Called when the right side of a JOIN (or a comma-separated FROM item) is a
/// `TableFactor::Derived { lateral: true, .. }`. The outer SELECT body's own
/// clauses apply to the returned body afterwards.
pub(crate) fn plan_lateral_join(args: LateralJoinArgs<'_>) -> Result<LateralBody> {
    let LateralJoinArgs {
        outer_plan,
        outer_alias,
        subquery,
        lateral_alias,
        left_join,
        outer_projection,
        outer_scope,
        catalog,
        functions,
        temporal,
    } = args;
    let select = match subquery.body.as_ref() {
        sqlparser::ast::SetExpr::Select(s) => s,
        _ => {
            return Err(SqlError::Unsupported {
                detail: "LATERAL subquery body must be a SELECT".into(),
            });
        }
    };

    let outer_alias_str = outer_alias.as_deref().unwrap_or("").to_string();

    let analysis = analyse_lateral_where(subquery, &outer_alias_str);

    // The outer operand of a correlation predicate is stripped from the inner
    // WHERE before conversion, so it is checked here or nowhere.
    let outer_qualifier = outer_alias.as_deref();
    for key in &analysis.equi_keys {
        outer_scope.check_name(outer_qualifier, &key.outer_col)?;
    }
    for (_, outer_col) in &analysis.non_equi {
        outer_scope.check_name(outer_qualifier, outer_col)?;
    }

    // Determine if this is the equi-correlated + TopK shape:
    //   - At least one equi-key correlation.
    //   - A LIMIT k on the subquery.
    //   - No non-equi correlations (those require LateralLoop).
    let has_equi = !analysis.equi_keys.is_empty();
    let inner_limit = limit_from_query(subquery)?;
    reject_lateral_offset(subquery)?;
    if let Some(inner_limit) = inner_limit.filter(|_| has_equi && analysis.non_equi.is_empty()) {
        plan_lateral_top_k(LateralTopKPlanArgs {
            outer_plan,
            outer_alias,
            select,
            subquery,
            equi_keys: analysis.equi_keys,
            inner_limit,
            lateral_alias,
            left_join,
            outer_projection,
            outer_scope,
            catalog,
            functions,
            temporal,
        })
    } else if has_equi
        && analysis.non_equi.is_empty()
        && let InnerScan {
            plan: inner_plan,
            reads_outer: false,
        } = build_inner_scan(InnerScanArgs {
            select,
            subquery,
            residual_where: analysis.remaining.clone(),
            lateral_alias,
            catalog,
            temporal,
            outer_scope,
            limit: None,
        })?
    {
        // Equi-correlated, no LIMIT: rewrite as a regular hash join.
        //
        // The equi correlations become the join keys. The inner side is a bare
        // scan of the inner collection carrying only the residual (equi-stripped)
        // WHERE; the outer alias never leaks into inner name resolution. The join
        // executor scans the inner collection by name, so the join key columns
        // are available on the merged rows.
        //
        // The hash join's inner side evaluates each evaluated inner entry over
        // its stored row. An entry that reads an outer column needs the outer
        // row, so that shape takes the loop below.
        //
        // Both sides carry the statement's one temporal scope. A side under a
        // qualifier lowers to its own engine scan, which reads it. The system
        // time and the valid time therefore reach both sides, and a valid-time
        // range is refused on each.
        let equi_on: Vec<(String, String)> = analysis
            .equi_keys
            .into_iter()
            .map(|c| (c.outer_col, c.inner_col))
            .collect();
        Ok(LateralBody::Join(LateralHashJoin {
            left: Box::new(outer_plan),
            right: Box::new(inner_plan),
            on: equi_on,
            join_type: if left_join {
                JoinType::Left
            } else {
                JoinType::Inner
            },
            condition: None,
            projection: outer_projection,
        }))
    } else {
        // General correlation — LateralLoop.
        //
        // The inner side is a bare scan of the inner collection carrying the
        // residual WHERE (`analysis.remaining`): non-correlated predicates plus
        // any non-equi correlated predicates (e.g. `e.log_time > u.created_at`).
        // The latter lower to `*Column` scan filters (`GtColumn`, ...) whose
        // outer operand is bound per outer row by the Data Plane executor via
        // `bind_outer_values`. Equi correlations are applied separately through
        // `correlation_predicates`, so they are excluded from `remaining` and
        // not duplicated here. The subquery is not routed through `plan_query`
        // because its WHERE references the outer alias, which is not resolvable
        // in the inner FROM scope.
        // The inner scan sorts and cuts each outer row's inner rows by the
        // subquery's ORDER BY and LIMIT.
        check_by_name_inner_side(catalog, temporal, &extract_inner_collection(select)?)?;
        let inner_plan = build_inner_scan(InnerScanArgs {
            select,
            subquery,
            residual_where: analysis.remaining,
            lateral_alias,
            catalog,
            temporal,
            outer_scope,
            limit: inner_limit,
        })?
        .plan;
        let correlation_predicates: Vec<(String, String)> = analysis
            .equi_keys
            .iter()
            .map(|c| (c.inner_col.clone(), c.outer_col.clone()))
            .collect();
        Ok(LateralBody::Loop(LateralLoopPlan {
            outer: Box::new(outer_plan),
            outer_alias,
            inner: Box::new(inner_plan),
            correlation_predicates,
            lateral_alias: lateral_alias.to_string(),
            projection: outer_projection,
            outer_row_cap: LATERAL_LOOP_CAP,
            join_filters: Vec::new(),
            left_join,
        }))
    }
}

/// Refuse a top-k or loop inner side the join cannot read at the statement's
/// cut.
///
/// The Data Plane runs a document scan of that side by collection name, once
/// per outer row, at the statement's system time and at no valid time.
///
/// - No collection holds a CTE's or a derived table's rows.
/// - A document scan finds no row of a collection on another engine.
/// - `AS OF VALID TIME` would apply to the outer side only.
/// - `AS OF SYSTEM TIME NULL` reads every version, which is no one cut.
fn check_by_name_inner_side(
    catalog: &dyn SqlCatalog,
    temporal: TemporalScope,
    inner_collection: &str,
) -> Result<()> {
    if catalog.is_statement_relation(inner_collection) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL reads its inner relation by collection name, and '{inner_collection}' \
                 is a CTE or derived table; name a stored collection inside LATERAL"
            ),
        });
    }
    if let Some(info) =
        catalog.resolve_relation(nodedb_types::DatabaseId::DEFAULT, inner_collection)?
    {
        match info.engine {
            EngineType::DocumentSchemaless | EngineType::DocumentStrict => {}
            EngineType::KeyValue
            | EngineType::Columnar
            | EngineType::Timeseries
            | EngineType::Spatial
            | EngineType::Array
            | EngineType::ContinuousAggregate => {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "LATERAL with LIMIT or a non-equality correlation scans its inner \
                         relation as documents, and '{inner_collection}' is on the {:?} engine; \
                         name a document collection inside LATERAL",
                        info.engine
                    ),
                });
            }
        }
    }
    if !matches!(temporal.valid_time, ValidTime::Any) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL on '{inner_collection}' cannot read FOR VALID_TIME / AS OF VALID TIME: \
                 the inner scan reads no valid time; filter the valid-time columns in WHERE"
            ),
        });
    }
    match temporal.system_time {
        SystemTimeScope::Current
        | SystemTimeScope::AsOf(_)
        | SystemTimeScope::Pinned { .. }
        | SystemTimeScope::TxnSnapshot { .. } => Ok(()),
        SystemTimeScope::AllVersions => Err(SqlError::Unsupported {
            detail: format!(
                "LATERAL on '{inner_collection}' cannot read AS OF SYSTEM TIME NULL: the join \
                 reads one state of each side; name a system time"
            ),
        }),
    }
}

/// Parameters for [`build_inner_scan`].
struct InnerScanArgs<'a> {
    select: &'a sqlparser::ast::Select,
    subquery: &'a ast::Query,
    residual_where: Option<ast::Expr>,
    lateral_alias: &'a str,
    catalog: &'a dyn SqlCatalog,
    temporal: TemporalScope,
    outer_scope: &'a TableScope,
    /// The subquery's LIMIT. `None` reads every matching inner row, and the
    /// scan then takes no ORDER BY either.
    limit: Option<usize>,
}

/// The inner scan of a LATERAL join.
struct InnerScan {
    plan: SqlPlan,
    /// Whether an evaluated inner entry reads an outer column.
    reads_outer: bool,
}

/// Build the inner `SqlPlan::Scan` for a LATERAL join.
///
/// The scan carries the residual WHERE as filters. Correlated non-equi
/// predicates survive as column-vs-column comparisons and lower to
/// runtime-bound `*Column` filters downstream; the executor binds the outer
/// operand per outer row. With a LIMIT the scan also carries the subquery's
/// ORDER BY.
fn build_inner_scan(args: InnerScanArgs<'_>) -> Result<InnerScan> {
    let InnerScanArgs {
        select,
        subquery,
        residual_where,
        lateral_alias,
        catalog,
        temporal,
        outer_scope,
        limit,
    } = args;
    let inner_collection = extract_inner_collection(select)?;
    let inner_alias = extract_inner_alias(select)?;
    let inner_info = catalog
        .resolve_relation(nodedb_types::DatabaseId::DEFAULT, &inner_collection)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: inner_collection.clone(),
        })?;
    temporal.require_bitemporal(&inner_collection, inner_info.bitemporal)?;
    // A correlated residual predicate names the outer relation, so the inner
    // scope nests inside it.
    let names: Vec<&str> = std::iter::once(inner_collection.as_str())
        .chain(inner_alias.as_deref())
        .collect();
    let inner_scope = TableScope::single(ResolvedTable {
        name: inner_collection.clone(),
        alias: inner_alias.clone(),
        info: inner_info.clone(),
    })?
    .nested_in(outer_scope.clone());
    let filters = match &residual_where {
        Some(expr) => crate::planner::select::convert_where_to_filters(expr, &inner_scope)?,
        None => Vec::new(),
    };
    // The inner SELECT list names the columns `x.*` lists. A join or loop
    // scans the inner collection by name, so it reads every stored field
    // and the list narrows only the lateral relation's columns.
    let projection = inner_projection(select, &inner_scope, &names)?;
    let sort_keys = match limit {
        Some(_) => inner_order_by(subquery, &inner_scope, &projection, &names)?,
        None => Vec::new(),
    };
    let reads_outer = evaluated_reads_outer(&projection);
    // The lateral subquery's output relation is named by the LATERAL alias, and
    // the inner table alias is private to the subquery. Downstream the scan
    // alias qualifies the inner columns on a merged join row, so it carries the
    // LATERAL alias and `x.a` resolves the way `LateralLoop` and `LateralTopK`
    // already name their inner columns.
    let plan = SqlPlan::Scan {
        collection: inner_collection,
        alias: Some(lateral_alias.to_string()),
        engine: inner_info.engine,
        filters,
        projection,
        sort_keys,
        limit,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal,
    };
    Ok(InnerScan { plan, reads_outer })
}

/// Parameters for [`plan_lateral_top_k`].
struct LateralTopKPlanArgs<'a> {
    outer_plan: SqlPlan,
    outer_alias: Option<String>,
    select: &'a sqlparser::ast::Select,
    subquery: &'a ast::Query,
    equi_keys: Vec<super::correlation::CorrelationEq>,
    inner_limit: usize,
    lateral_alias: &'a str,
    left_join: bool,
    outer_projection: Vec<Projection>,
    outer_scope: &'a TableScope,
    catalog: &'a dyn SqlCatalog,
    functions: &'a FunctionRegistry,
    temporal: TemporalScope,
}

/// Plan the `LateralTopK` variant: equi-correlated + ORDER BY + LIMIT k.
fn plan_lateral_top_k(args: LateralTopKPlanArgs<'_>) -> Result<LateralBody> {
    let LateralTopKPlanArgs {
        outer_plan,
        outer_alias,
        select,
        subquery,
        equi_keys,
        inner_limit,
        lateral_alias,
        left_join,
        outer_projection,
        outer_scope,
        catalog,
        functions,
        temporal,
    } = args;
    // Build a bare inner Scan without correlation filters (those are injected
    // at runtime per outer row).
    let inner_collection = extract_inner_collection(select)?;
    check_by_name_inner_side(catalog, temporal, &inner_collection)?;
    catalog
        .resolve_relation(nodedb_types::DatabaseId::DEFAULT, &inner_collection)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: inner_collection.clone(),
        })?;
    // The Top-K plan does not retain the inner alias, but it must still reject
    // malformed aliases before expressions referencing them are lowered.
    let inner_alias = extract_inner_alias(select)?;
    let inner_scope = TableScope::resolve_from(catalog, functions, temporal, &select.from)?
        .nested_in(outer_scope.clone());
    let mut names: Vec<&str> = vec![inner_collection.as_str()];
    names.extend(inner_alias.as_deref());
    let inner_projection = inner_projection(select, &inner_scope, &names)?;
    let inner_filters =
        inner_non_correlated_filters(select, outer_alias.as_deref().unwrap_or(""), &inner_scope)?;

    // The inner scan sorts by the subquery's ORDER BY. A key over an
    // evaluated inner alias sorts by the entry's expression.
    let inner_order_by = inner_order_by(subquery, &inner_scope, &inner_projection, &names)?;

    let correlation_keys: Vec<(String, String)> = equi_keys
        .into_iter()
        .map(|c| (c.outer_col, c.inner_col))
        .collect();

    Ok(LateralBody::TopK(LateralTopKPlan {
        outer: Box::new(outer_plan),
        outer_alias,
        inner_collection,
        inner_projection,
        inner_filters,
        inner_order_by,
        inner_limit,
        correlation_keys,
        lateral_alias: lateral_alias.to_string(),
        projection: outer_projection,
        join_filters: Vec::new(),
        left_join,
        temporal,
    }))
}
