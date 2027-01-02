// SPDX-License-Identifier: Apache-2.0

//! LATERAL join planning: classify correlation shape and emit the appropriate
//! `SqlPlan::LateralTopK`, `SqlPlan::LateralLoop` or hash join body.

use sqlparser::ast;

use super::body::{LateralBody, LateralHashJoin};
use super::correlation::{CorrelationEq, analyse_lateral_where_in_scope};
use super::inner_order::inner_order_by;
use super::inner_projection::inner_projection;
use super::inner_scan::{InnerScan, InnerScanArgs, build_inner_scan, check_by_name_inner_side};
use super::outer_bare::{SubqueryNames, mark_outer_references};
use super::outer_ref::{marked_outer_scope, marked_qualifier, marked_relation, reads_marked};
use super::subquery::{
    extract_inner_alias, extract_inner_collection, inner_non_correlated_filters,
    inner_reference_name, limit_from_query, reject_lateral_offset,
};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::select::has_aggregation;
use crate::resolver::columns::TableScope;
use crate::temporal::TemporalScope;
use crate::types::*;

/// The maximum outer-row count allowed for `LateralLoop` queries.
pub const LATERAL_LOOP_CAP: usize = 100_000;

/// The relations the outer side of a LATERAL join reads.
pub enum LateralOuter {
    /// One relation, by alias or name. Its rows key each field bare. `None`
    /// names no relation, so no outer reference correlates.
    Relation(Option<String>),
    /// Every relation joined before the LATERAL, by alias or name. Their
    /// merged rows key each field `qualifier.column`.
    Merged(Vec<String>),
}

impl LateralOuter {
    /// The names an outer reference in the subquery qualifies its column by.
    fn names(&self) -> Vec<&str> {
        match self {
            Self::Relation(alias) => alias.as_deref().into_iter().collect(),
            Self::Merged(names) => names.iter().map(String::as_str).collect(),
        }
    }

    /// Whether the outer rows are merged rows.
    fn merged(&self) -> bool {
        match self {
            Self::Relation(_) => false,
            Self::Merged(_) => true,
        }
    }

    /// The alias the plan names its outer side by. A merged outer row keys
    /// its fields by their own qualifiers, so it takes none.
    fn plan_alias(self) -> Option<String> {
        match self {
            Self::Relation(alias) => alias,
            Self::Merged(_) => None,
        }
    }
}

/// Parameters for [`plan_lateral_join`].
pub struct LateralJoinArgs<'a> {
    /// Plan for the driving (outer) side.
    pub outer_plan: SqlPlan,
    /// The relations of the outer side, for correlation detection.
    pub outer: LateralOuter,
    /// The LATERAL inner subquery.
    pub subquery: &'a ast::Query,
    /// Alias given to the LATERAL in the SQL (e.g. `x` in `LATERAL (...) x`).
    pub lateral_alias: &'a str,
    /// True when the enclosing join is LEFT JOIN LATERAL (outer rows
    /// preserved when inner produces no rows).
    pub left_join: bool,
    /// True when the join tests ON subqueries per merged row. A hash join
    /// tests no subquery, so the join takes the loop or top-k shape.
    pub on_subqueries: bool,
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
/// Called when the right side of a JOIN is a
/// `TableFactor::Derived { lateral: true, .. }`. A comma LATERAL folds into
/// such a join first. The outer SELECT body's own clauses apply to the
/// returned body afterwards.
pub(crate) fn plan_lateral_join(args: LateralJoinArgs<'_>) -> Result<LateralBody> {
    let LateralJoinArgs {
        outer_plan,
        outer,
        subquery,
        lateral_alias,
        left_join,
        on_subqueries,
        outer_projection,
        outer_scope,
        catalog,
        functions,
        temporal,
    } = args;
    let written = match subquery.body.as_ref() {
        sqlparser::ast::SetExpr::Select(s) => s,
        _ => {
            return Err(SqlError::Unsupported {
                detail: "LATERAL subquery body must be a SELECT".into(),
            });
        }
    };

    // The join scans one inner relation per outer row. A second relation of
    // the subquery has no place in the plan.
    if written.from.len() > 1 || written.from.iter().any(|item| !item.joins.is_empty()) {
        return Err(SqlError::Unsupported {
            detail: "a LATERAL subquery that reads the outer row can read one relation of its \
                     own. Join the other relations in the outer query"
                .into(),
        });
    }

    if written.distinct.is_some() {
        return Err(SqlError::Unsupported {
            detail: "LATERAL subquery with DISTINCT is not supported".into(),
        });
    }

    // The join evaluates the inner SELECT list once per stored row, so no
    // group state exists. A grouped subquery would answer row by row.
    let grouped = !matches!(
        &written.group_by,
        ast::GroupByExpr::Expressions(exprs, _) if exprs.is_empty()
    );
    if grouped || written.having.is_some() || has_aggregation(written, functions) {
        return Err(SqlError::Unsupported {
            detail: "LATERAL subquery with GROUP BY, HAVING or an aggregate is not supported. \
                     Aggregate in the outer query, or join a grouped subquery"
                .into(),
        });
    }

    // Names resolve inner-first. Each outer reference takes its relation's
    // marked qualifier, so an inner relation named like an outer one stays
    // apart from it.
    let inner_name = inner_reference_name(written)?;
    let outer_names = outer.names();
    let own_scope = TableScope::resolve_from(catalog, functions, temporal, &written.from)?;
    let marked = mark_outer_references(
        subquery,
        &SubqueryNames {
            inner_scope: &own_scope,
            inner_name: &inner_name,
            outer_scope,
            outer_names: &outer_names,
        },
    )?;
    let subquery = &marked;
    let sqlparser::ast::SetExpr::Select(select) = subquery.body.as_ref() else {
        return Err(SqlError::Unsupported {
            detail: "LATERAL subquery body must be a SELECT".into(),
        });
    };
    let marked_scope = marked_outer_scope(outer_scope, &outer_names)?;
    let outer_name_list: Vec<String> = outer_names.iter().copied().map(marked_qualifier).collect();
    let marked_names: Vec<&str> = outer_name_list.iter().map(String::as_str).collect();

    let mut analysis = analyse_lateral_where_in_scope(subquery, &marked_names, &own_scope);
    // A correlation names its outer relation by the relation's own name, the
    // name its rows key the relation's fields by.
    for outer_column in analysis
        .equi_keys
        .iter_mut()
        .map(|key| &mut key.outer)
        .chain(analysis.non_equi.iter_mut().map(|key| &mut key.outer))
    {
        if let Some(relation) = marked_relation(&outer_column.table) {
            outer_column.table = relation.to_string();
        }
    }

    // Both operands of a correlation predicate are stripped from the inner
    // WHERE before conversion (for equi keys), so both are checked here: the
    // outer operand against `outer_scope` and the inner column against `own_scope`.
    let inner_qualifier = (own_scope.tables.len() == 1).then_some(inner_name.as_str());
    for key in &analysis.equi_keys {
        outer_scope.check_name(Some(key.outer.table.as_str()), &key.outer.column)?;
        own_scope.check_name(inner_qualifier, &key.inner_col)?;
    }
    for correlation in &analysis.non_equi {
        outer_scope.check_name(
            Some(correlation.outer.table.as_str()),
            &correlation.outer.column,
        )?;
        own_scope.check_name(inner_qualifier, &correlation.inner_col)?;
    }
    // A residual predicate that reads the outer row binds per outer row, so
    // only the loop evaluates it.
    let residual_reads_outer = analysis.remaining.as_ref().is_some_and(reads_marked);
    let merged = outer.merged();
    let outer_alias = outer.plan_alias();

    // Determine if this is the equi-correlated + TopK shape:
    //   - At least one equi-key correlation.
    //   - A LIMIT k on the subquery.
    //   - No non-equi correlations (those require LateralLoop).
    let has_equi = !analysis.equi_keys.is_empty();
    let inner_limit = limit_from_query(subquery)?;
    reject_lateral_offset(subquery)?;
    let equi_only = has_equi && analysis.non_equi.is_empty() && !residual_reads_outer;
    if let Some(inner_limit) = inner_limit.filter(|_| equi_only) {
        plan_lateral_top_k(LateralTopKPlanArgs {
            outer_plan,
            outer_alias,
            outer_names: &outer_name_list,
            merged,
            select,
            subquery,
            equi_keys: analysis.equi_keys,
            inner_limit,
            lateral_alias,
            left_join,
            outer_projection,
            outer_scope: &marked_scope,
            catalog,
            functions,
            temporal,
        })
    } else if equi_only
        && !on_subqueries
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
            outer_scope: &marked_scope,
            limit: None,
        })?
    {
        // Equi-correlated, no LIMIT: rewrite as a regular hash join.
        //
        // The equi correlations become the join keys. The inner side is a bare
        // scan of the inner collection carrying only the residual (equi-stripped)
        // WHERE. The outer alias never leaks into inner name resolution. The join
        // executor scans the inner collection by name, so the join key columns
        // are available on the merged rows. A merged outer row keys its fields
        // by qualifier, so its join key is the qualified name.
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
            .map(|c| (c.outer.row_key(merged), c.inner_col))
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
            outer_scope: &marked_scope,
            limit: inner_limit,
        })?
        .plan;
        let correlation_predicates: Vec<(String, String)> = analysis
            .equi_keys
            .into_iter()
            .map(|c| (c.inner_col, c.outer.row_key(merged)))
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
            on_subqueries: Vec::new(),
            left_join,
        }))
    }
}

/// Parameters for [`plan_lateral_top_k`].
struct LateralTopKPlanArgs<'a> {
    outer_plan: SqlPlan,
    outer_alias: Option<String>,
    /// The marked qualifiers of the outer relations.
    outer_names: &'a [String],
    /// Whether the outer rows are merged rows.
    merged: bool,
    select: &'a sqlparser::ast::Select,
    subquery: &'a ast::Query,
    equi_keys: Vec<CorrelationEq>,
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
        outer_names,
        merged,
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
    // An alias hides the collection name, so a reference by that name reads
    // an outer relation.
    let names = [inner_alias.as_deref().unwrap_or(inner_collection.as_str())];
    let inner_projection = inner_projection(select, &inner_scope, &names)?;
    let outer_names: Vec<&str> = outer_names.iter().map(String::as_str).collect();
    let inner_filters = inner_non_correlated_filters(select, &outer_names, &inner_scope)?;

    // The inner scan sorts by the subquery's ORDER BY. A key over an
    // evaluated inner alias sorts by the entry's expression.
    let inner_order_by = inner_order_by(subquery, &inner_scope, &inner_projection, &names)?;

    let correlation_keys: Vec<(String, String)> = equi_keys
        .into_iter()
        .map(|c| (c.outer.row_key(merged), c.inner_col))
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
        on_subqueries: Vec::new(),
        left_join,
        temporal,
    }))
}

#[cfg(test)]
mod tests {
    use crate::catalog::SqlCatalogError;
    use crate::error::SqlError;
    use crate::types::{CollectionInfo, EngineType, SqlCatalog};
    use nodedb_types::DatabaseId;

    struct TwoTables;

    impl SqlCatalog for TwoTables {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            if matches!(name, "a" | "b") {
                Ok(Some(CollectionInfo {
                    name: name.into(),
                    engine: EngineType::DocumentSchemaless,
                    columns: Vec::new(),
                    primary_key: Some("id".into()),
                    indexes: Vec::new(),
                    has_auto_tier: false,
                    bitemporal: false,
                    primary: nodedb_types::PrimaryEngine::Document,
                    vector_primary: None,
                    partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                    open_schema: true,
                    text_indexes: None,
                    vector_indexes: None,
                }))
            } else {
                Ok(None)
            }
        }
    }

    #[test]
    fn lateral_subquery_with_distinct_is_refused() {
        let err = crate::plan_sql(
            "SELECT a.id, l.x FROM a CROSS JOIN LATERAL (SELECT DISTINCT b.x FROM b WHERE b.a_id = a.id) AS l",
            &TwoTables,
        )
        .expect_err("DISTINCT in LATERAL must be refused");
        assert!(matches!(err, SqlError::Unsupported { .. }), "{err:?}");
    }
}
