// SPDX-License-Identifier: Apache-2.0

//! HAVING planning: bind the predicate to computed aggregate columns.
//!
//! A HAVING predicate is evaluated against finalized group rows, so every
//! aggregate it mentions must (a) actually be computed and (b) be addressed by
//! the column name it lands under.
//!
//! Left untranslated, `HAVING SUM(amount) > 0` reaches the executor as a
//! literal `sum(...)` *call* over a group row that has no such column and no
//! scalar `sum` to apply — every group fails the predicate and the query
//! returns nothing, for data that plainly satisfies it. And an aggregate named
//! only in HAVING was never added to the aggregate list, so it was never
//! computed at all.
//!
//! HAVING filters *before* aggregates are renamed to their user aliases, so it
//! binds to the canonical key.
//!
//! A group row carries a computed GROUP BY key (`lower(t)`) under its
//! `group_{index}` row name, and none of the input columns the key reads. So
//! each sub-expression equal to a computed key binds to that row column. A
//! column that is neither a GROUP BY key nor inside an aggregate is SQLSTATE
//! `42803`.

use sqlparser::ast;

use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{BindName, bind_having_aggregate_calls};
use crate::planner::agg_naming::{aggregate_output_key, group_key_row_names};
use crate::planner::ast_helpers::{flatten_and_expr, rebuild_and_expr};
use crate::planner::compare_type::group_row_column_types;
use crate::planner::group_key_bind::{
    GroupKeyColumns, computed_key_row_names, require_grouped_columns,
};
use crate::planner::lateral::predicate_walk::holds_subquery;
use crate::planner::select::select_output_aliases;
use crate::planner::subquery::{
    SubqueryJoin, extract::scalar_value_scope, quantified_scalar::rewrite_quantified_exprs,
};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::{AggregateExpr, Filter, SqlCatalog, SqlExpr};

/// Result of planning a `HAVING` clause that may contain subquery predicates.
pub(crate) struct HavingSubqueriesPlan {
    /// Conjuncts without subqueries, evaluated on the `Aggregate` node directly.
    pub plain_having: Vec<Filter>,
    /// Joins implementing subqueries in remaining `HAVING` conjuncts, evaluated
    /// over finalized group rows.
    pub post_joins: Vec<SubqueryJoin>,
    /// Post-aggregate `HAVING` predicates evaluated after `post_joins`.
    pub post_filters: Vec<Filter>,
}

/// Whether `select` has a `HAVING` clause containing any subquery at any depth.
pub(crate) fn has_having_subqueries(select: &ast::Select) -> bool {
    select.having.as_ref().is_some_and(holds_subquery)
}

/// Convert a HAVING clause into filters over finalized group rows.
///
/// `aggregates` is extended in place with any aggregate that appears only in
/// HAVING, so it is computed alongside the projected ones. `group_by` holds
/// the GROUP BY keys, converted in `scope`.
pub fn plan_having(
    having: &ast::Expr,
    projection: &[ast::SelectItem],
    group_by: &[SqlExpr],
    aggregates: &mut Vec<AggregateExpr>,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<Vec<Filter>> {
    let rewritten = bind_having_aggregate_calls(
        having,
        projection,
        group_by,
        aggregates,
        functions,
        BindName::Canonical,
        scope,
    )?;

    // Any aggregate call still standing is one this rewrite did not reach.
    // Failing loudly beats handing the executor a predicate that silently
    // matches no group.
    if contains_aggregate(&rewritten, functions) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "HAVING predicate shape is not supported: aggregate call in `{having}` could not \
                 be bound to a computed group column"
            ),
        });
    }

    // The rewritten predicate addresses computed group columns: an
    // aggregate's canonical key, its output alias, a computed GROUP BY key's
    // row name, or a SELECT-list alias.
    let output_names: Vec<String> = aggregates
        .iter()
        .map(aggregate_output_key)
        .chain(aggregates.iter().map(|a| a.alias.clone()))
        .chain(computed_key_row_names(group_by))
        .chain(select_output_aliases(projection))
        .collect();
    // The GROUP BY keys carry the naming of `scope`, so the predicate binds
    // to them and is checked against them in that naming.
    let key_names = group_key_row_names(group_by);
    let typed_cols =
        group_row_column_types(group_by, &key_names, &key_names, aggregates, scope, true);
    let bind_scope = scope.with_output_names(output_names.iter().cloned());
    let keyed = GroupKeyColumns::new(group_by, &bind_scope).bind(&rewritten);
    let key_scope = bind_scope.with_typed_output_columns(typed_cols);
    let checked = convert_expr(&keyed, &ColumnScope::Relations(&key_scope))?;
    require_grouped_columns(&checked, group_by, &output_names, &key_scope)?;

    // The filter reads the aggregate's output rows. Over a join they key a
    // group column by its bare name, never by the merged row's
    // `qualifier.column`.
    let output_naming = match scope.column_naming() {
        ColumnNaming::JoinRow | ColumnNaming::OutputRow => ColumnNaming::OutputRow,
        ColumnNaming::AsWritten | ColumnNaming::JoinWriteRow => ColumnNaming::AsWritten,
    };
    let having_scope = key_scope.with_column_naming(output_naming);
    crate::planner::select::convert_where_to_filters(&keyed, &having_scope)
}

/// Inputs for planning a `HAVING` clause that may contain subquery predicates.
pub(crate) struct HavingSubqueryInput<'a> {
    pub having: &'a ast::Expr,
    pub projection: &'a [ast::SelectItem],
    pub group_by: &'a [SqlExpr],
    pub aggregates: &'a mut Vec<AggregateExpr>,
    pub functions: &'a FunctionRegistry,
    pub scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub temporal: crate::TemporalScope,
    pub first_scalar_index: usize,
}

/// Plan a `HAVING` clause that may hold quantified (`ANY`/`SOME`/`ALL`) or
/// scalar subqueries.
///
/// Top-level `AND` conjuncts free of subqueries stay on `Aggregate.having`.
/// Conjuncts holding a subquery rewrite via
/// [`crate::planner::subquery::quantified_scalar::rewrite_quantified_exprs`],
/// validate against group keys/aggregates (`42803`), and return as post-aggregate
/// joins + filters evaluated over finalized group rows.
pub(crate) fn plan_having_with_subqueries(
    input: HavingSubqueryInput<'_>,
) -> Result<HavingSubqueriesPlan> {
    let HavingSubqueryInput {
        having,
        projection,
        group_by,
        aggregates,
        functions,
        scope,
        catalog,
        temporal,
        first_scalar_index,
    } = input;

    if !holds_subquery(having) {
        let plain_having = plan_having(having, projection, group_by, aggregates, functions, scope)?;
        return Ok(HavingSubqueriesPlan {
            plain_having,
            post_joins: Vec::new(),
            post_filters: Vec::new(),
        });
    }

    let mut conjuncts = Vec::new();
    flatten_and_expr(having, &mut conjuncts);
    let (with_subquery, plain): (Vec<ast::Expr>, Vec<ast::Expr>) =
        conjuncts.into_iter().partition(holds_subquery);

    let plain_having = if plain.is_empty() {
        Vec::new()
    } else {
        plan_having(
            &rebuild_and_expr(plain),
            projection,
            group_by,
            aggregates,
            functions,
            scope,
        )?
    };

    let sub_having = rebuild_and_expr(with_subquery);
    let mut rewritten = bind_having_aggregate_calls(
        &sub_having,
        projection,
        group_by,
        aggregates,
        functions,
        BindName::Output,
        scope,
    )?;
    if contains_aggregate(&rewritten, functions) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "HAVING predicate shape is not supported: aggregate call in `{having}` could not \
                 be bound to a computed group column"
            ),
        });
    }

    let (post_joins, qualifiers) = rewrite_quantified_exprs(
        &mut rewritten,
        first_scalar_index,
        scope,
        catalog,
        functions,
        temporal,
    )?;
    if holds_subquery(&rewritten) {
        return Err(SqlError::FeatureNotSupported {
            detail: "unsupported subquery shape in HAVING clause; quantified (ANY/SOME/ALL) and \
                     scalar subqueries are supported"
                .into(),
        });
    }

    let output_names: Vec<String> = aggregates
        .iter()
        .map(aggregate_output_key)
        .chain(aggregates.iter().map(|a| a.alias.clone()))
        .chain(computed_key_row_names(group_by))
        .chain(select_output_aliases(projection))
        .collect();
    let key_names = group_key_row_names(group_by);
    let typed_cols =
        group_row_column_types(group_by, &key_names, &key_names, aggregates, scope, false);
    let bind_scope = scope.with_output_names(output_names.iter().cloned());
    let keyed = GroupKeyColumns::new(group_by, &bind_scope).bind(&rewritten);
    let key_scope = bind_scope.with_typed_output_columns(typed_cols);
    let checked_scope = scalar_value_scope(&key_scope, qualifiers)?;
    let checked = convert_expr(&keyed, &ColumnScope::Relations(&checked_scope))?;
    require_grouped_columns(&checked, group_by, &output_names, &checked_scope)?;

    let output_naming = match scope.column_naming() {
        ColumnNaming::JoinRow | ColumnNaming::OutputRow => ColumnNaming::OutputRow,
        ColumnNaming::AsWritten | ColumnNaming::JoinWriteRow => ColumnNaming::AsWritten,
    };
    let having_scope = checked_scope.with_column_naming(output_naming);
    let post_filters = crate::planner::select::convert_where_to_filters_with_catalog(
        &keyed,
        &having_scope,
        catalog,
    )?;

    Ok(HavingSubqueriesPlan {
        plain_having,
        post_joins,
        post_filters,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::select::{GroupedScalars, plan_grouped_scalars};
    use crate::planner::subquery::SelectListScalars;
    use crate::types::*;
    use crate::valid_time::test_catalog::Catalog;

    fn having_catalog() -> Catalog {
        let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                col("id", SqlDataType::String, true),
                col("k", SqlDataType::String, false),
                col("v", SqlDataType::Int64, false),
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };
        Catalog(vec![tbl("t"), tbl("s")])
    }

    fn plan_grouped_with_having(sql: &str) -> Result<SqlPlan> {
        let cat = having_catalog();
        let functions = FunctionRegistry::new();
        let temporal = crate::TemporalScope::default();
        let stmts = crate::parser::statement::parse_sql(sql)?;
        let ast::Statement::Query(query) = &stmts[0] else {
            panic!("expected query");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        let scope = TableScope::resolve_from(&cat, &functions, temporal, &select.from)?;
        let table = scope.single_table().expect("single table").clone();
        let planned = crate::planner::aggregate::plan_aggregate(
            crate::planner::aggregate::AggregateQuery {
                select,
                order_by: query.order_by.as_ref(),
                table: &table,
                filters: &[],
                scope: &scope,
                catalog: &cat,
                temporal: &temporal,
                input_joins: false,
                first_having_index: 0,
                time_key: None,
            },
            &functions,
        )?;
        let mut agg = planned.plan;
        let scalars = SelectListScalars::without_scalars(&select.projection);
        crate::planner::group_pk_dep::expand_scalar_outer_deps(
            &mut agg,
            &planned.having_joins,
            &scope,
            &temporal,
        );
        plan_grouped_scalars(GroupedScalars {
            grouped: agg,
            scalars,
            having_joins: planned.having_joins,
            having_filters: planned.having_filters,
            order_by: query.order_by.as_ref(),
            distinct: crate::planner::join::distinct_on::SelectDistinct::None,
            functions: &functions,
            scope: &scope,
        })
    }

    #[test]
    fn having_uncorrelated_and_correlated_quantified_subqueries() {
        let uncorr = plan_grouped_with_having(
            "SELECT k, max(v) FROM t GROUP BY k HAVING max(v) > ALL (SELECT v FROM s)",
        )
        .expect("uncorrelated HAVING ALL");
        let SqlPlan::Subquery { input, .. } = uncorr else {
            panic!("expected Subquery tail, got {uncorr:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarCross,
                ref filters,
                ..
            } if !filters.is_empty()
        ));

        let corr = plan_grouped_with_having(
            "SELECT k, count(*) FROM t GROUP BY k HAVING count(*) = ANY (SELECT v FROM s WHERE s.k = t.k)",
        )
        .expect("correlated HAVING ANY");
        let SqlPlan::Subquery { input, .. } = corr else {
            panic!("expected Subquery tail, got {corr:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarLeft,
                ref filters,
                ..
            } if !filters.is_empty()
        ));

        // Alias rename (`SELECT k AS label ... GROUP BY k HAVING k = ANY (...)`).
        let aliased = plan_grouped_with_having(
            "SELECT k AS label, count(*) FROM t GROUP BY k HAVING k = ANY (SELECT k FROM s)",
        )
        .expect("aliased GROUP BY column in HAVING ANY");
        let SqlPlan::Subquery { input, .. } = aliased else {
            panic!("expected Subquery tail, got {aliased:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarCross,
                ..
            }
        ));
    }

    #[test]
    fn having_reads_the_group_key_when_an_aggregate_alias_has_its_name() {
        let plan = plan_grouped_with_having("SELECT SUM(v) AS k FROM t GROUP BY k HAVING k = 'a'")
            .expect("a group key named like an alias plans");
        let mut node = &plan;
        let having = loop {
            match node {
                SqlPlan::Subquery { input, .. } => node = &**input,
                SqlPlan::Aggregate { having, .. } => break having,
                other => panic!("expected an Aggregate under the tail, got {other:?}"),
            }
        };
        let text = format!("{having:?}");
        assert!(
            text.contains("name: \"k\"") && !text.to_lowercase().contains("sum"),
            "HAVING must filter the group key `k`, not the aggregate: {text}"
        );
    }

    #[test]
    fn having_binds_a_subquery_conjunct_to_the_group_key_like_a_plain_one() {
        let plan = plan_grouped_with_having(
            "SELECT SUM(v) AS k FROM t GROUP BY k HAVING k = 'a' AND k = ANY (SELECT k FROM s)",
        )
        .expect("a group key named like an alias plans with a subquery conjunct");
        let SqlPlan::Subquery { input, .. } = &plan else {
            panic!("expected Subquery tail, got {plan:?}");
        };
        let SqlPlan::Join { filters, .. } = &**input else {
            panic!("expected a Join under the tail, got {input:?}");
        };
        let filters = format!("{filters:?}");
        assert!(
            filters.contains("name: \"k\"") && !filters.to_lowercase().contains("sum"),
            "the subquery conjunct must read the group key `k`: {filters}"
        );
        let mut node = &**input;
        let plain = loop {
            match node {
                SqlPlan::Join { left, .. } => node = &**left,
                SqlPlan::Aggregate { having, .. } => break having,
                other => panic!("expected an Aggregate under the Join, got {other:?}"),
            }
        };
        let plain = format!("{plain:?}");
        assert!(
            plain.contains("name: \"k\"") && !plain.to_lowercase().contains("sum"),
            "the plain conjunct must read the group key `k`: {plain}"
        );
    }

    #[test]
    fn having_rejects_ungrouped_columns_on_lhs_and_in_correlation() {
        for sql in [
            "SELECT k, count(*) FROM t GROUP BY k HAVING v = ANY (SELECT v FROM s)",
            "SELECT k, count(*) FROM t GROUP BY k HAVING count(*) = ANY (SELECT v FROM s WHERE s.v = t.v)",
        ] {
            let err = plan_grouped_with_having(sql).expect_err(sql);
            assert!(
                matches!(err, SqlError::UngroupedColumn { .. }),
                "expected UngroupedColumn for `{sql}`, got {err:?}"
            );
        }
    }
}
