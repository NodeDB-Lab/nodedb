// SPDX-License-Identifier: Apache-2.0

//! A SELECT with no FROM clause: `SELECT 1`, `SELECT count(*)`,
//! `SELECT 1 WHERE EXISTS (SELECT 1 FROM t)`.
//!
//! A SELECT list with no aggregate and no scalar subquery folds at plan time
//! into its one row. Any other FROM-less SELECT reads one constant row of no
//! column, as PostgreSQL does. Its WHERE, scalar subqueries, aggregates,
//! GROUP BY and HAVING plan over that row as they plan over a join's merged
//! rows.
//!
//! A WHERE with no subquery folds at plan time when the constant folder
//! reduces it. A true WHERE keeps the row, and a false or NULL one filters
//! it out. Any other WHERE filters the row at run time.

use sqlparser::ast::{self, Select};

use super::helpers::convert_projection;
use super::select_stmt::{PlannedSelect, has_aggregation, joined_rows_naming};
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::join::joined_tail::{JoinedSelect, finish_joined_select};
use crate::planner::lateral::predicate_walk::holds_subquery;
use crate::planner::subquery::holds_select_list_scalar;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::temporal::TemporalScope;
use crate::types::*;

/// The inputs of one FROM-less SELECT.
pub(super) struct ConstantSelect<'a> {
    pub select: &'a Select,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: TemporalScope,
    /// The query's ORDER BY. DISTINCT ON ranks the rows by it.
    pub order_by: Option<&'a ast::OrderBy>,
}

/// Plan a FROM-less SELECT. A maintenance function (`ARRAY_FLUSH` /
/// `ARRAY_COMPACT`) plans as itself.
pub(super) fn plan_constant_select(
    query: ConstantSelect<'_>,
    scope: TableScope,
) -> Result<PlannedSelect> {
    let ConstantSelect {
        select,
        catalog,
        functions,
        temporal,
        order_by,
    } = query;
    if let Some(plan) =
        crate::planner::array_fn::try_plan_array_maint_fn(&select.projection, catalog)?
    {
        return Ok(PlannedSelect { plan, scope });
    }
    let verdict = fold_where(select, catalog, functions, &scope)?;
    if verdict.selection.is_none()
        && !has_aggregation(select, functions)
        && !holds_select_list_scalar(&select.projection)
    {
        let plan = fold_select_list(select, catalog, functions, &scope, verdict.volatile)?;
        return Ok(PlannedSelect { plan, scope });
    }
    let mut body = select.clone();
    body.selection = verdict.selection;
    let one_row = SqlPlan::ConstantResult {
        columns: Vec::new(),
        values: Vec::new(),
        cast_types: Vec::new(),
        volatile: verdict.volatile,
    };
    let plan = finish_joined_select(JoinedSelect {
        select: &body,
        plan: one_row,
        scope: &scope,
        catalog,
        functions,
        temporal,
        order_by,
    })?;
    let naming = joined_rows_naming(&plan);
    Ok(PlannedSelect {
        plan,
        scope: scope.with_column_naming(naming),
    })
}

/// What a FROM-less WHERE leaves of the constant row.
struct WhereVerdict {
    /// The WHERE the row plans under. `None` keeps the row. A folded false
    /// or NULL WHERE is the literal `false`.
    selection: Option<ast::Expr>,
    /// Whether the folded WHERE called a volatile function. Its plan is then
    /// never cached, so the next execution evaluates the call again.
    volatile: bool,
}

/// Fold the WHERE of a FROM-less SELECT. A WHERE that holds a subquery stays
/// as written: a subquery join plans it over the constant row. So does one
/// the folder cannot reduce.
fn fold_where(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<WhereVerdict> {
    let Some(selection) = &select.selection else {
        return Ok(WhereVerdict {
            selection: None,
            volatile: false,
        });
    };
    if holds_subquery(selection) {
        return Ok(WhereVerdict {
            selection: Some(selection.clone()),
            volatile: false,
        });
    }
    let mut predicate =
        crate::resolver::expr::convert_expr(selection, &ColumnScope::Relations(scope))?;
    let volatile = crate::types::plan::expr_is_volatile(&predicate);
    let crs = catalog.crs_context();
    let session = catalog.session_context();
    if crate::planner::session_substitute::resolve_session_expr(&mut predicate, &session, &crs) {
        catalog.mark_session_dependent();
    }
    let folded = crate::planner::const_fold::fold_constant_scoped(
        &predicate,
        functions,
        crate::planner::const_fold::FoldScope::Once,
        &crs,
    )?;
    let keeps_row = match folded {
        // A predicate the folder cannot reduce filters the row at run time.
        None => {
            return Ok(WhereVerdict {
                selection: Some(selection.clone()),
                volatile: false,
            });
        }
        Some(SqlValue::Bool(keeps)) => keeps,
        Some(SqlValue::Null) => false,
        Some(other) => return Err(super::where_type::non_boolean_where(&predicate, &other)),
    };
    Ok(WhereVerdict {
        selection: (!keeps_row).then(|| ast::Expr::Value(ast::Value::Boolean(false).into())),
        volatile,
    })
}

/// The one row a FROM-less SELECT list folds to. `volatile` marks a WHERE
/// that called a volatile function.
fn fold_select_list(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    scope: &TableScope,
    mut volatile: bool,
) -> Result<SqlPlan> {
    let projection = convert_projection(&select.projection, scope)?;
    let mut columns = Vec::new();
    let mut values = Vec::new();
    let mut cast_types = Vec::new();
    for (i, proj) in projection.iter().enumerate() {
        cast_types.push(match proj {
            Projection::Computed {
                expr: SqlExpr::Cast { to_type, .. },
                ..
            } => Some(to_type.clone()),
            // A predicate is boolean, so `SELECT 1 = NULL` is a NULL boolean.
            Projection::Computed { expr, .. }
                if crate::planner::predicate_fold::is_predicate_expr(expr) =>
            {
                Some("BOOLEAN".into())
            }
            // An integer expression folds to an `i64`. Its PostgreSQL
            // width types the column: `SELECT 1` is `integer`, and
            // `SELECT 1::INT8 * 2` is `bigint`.
            Projection::Computed { expr, .. } => {
                crate::resolver::expr::int_width_of(expr, &ColumnScope::Relations(scope))
                    .map(|width| width.type_name().to_ascii_uppercase())
            }
            _ => None,
        });
        match proj {
            Projection::Computed { expr, alias } => {
                columns.push(alias.clone());
                volatile |= crate::types::plan::expr_is_volatile(expr);
                values.push(crate::planner::catalog_expr_fold::eval_catalog_constant(
                    expr, catalog, functions,
                )?);
            }
            Projection::Column(name) => {
                columns.push(name.clone());
                values.push(SqlValue::Null);
            }
            _ => {
                columns.push(format!("col{i}"));
                values.push(SqlValue::Null);
            }
        }
    }
    Ok(SqlPlan::ConstantResult {
        columns,
        values,
        cast_types,
        volatile,
    })
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::types::*;

    /// A catalog of one schemaless collection, `orders`.
    struct Catalog;

    impl SqlCatalog for Catalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            if name != "orders" {
                return Ok(None);
            }
            Ok(Some(CollectionInfo {
                name: "orders".into(),
                engine: EngineType::DocumentSchemaless,
                columns: Vec::new(),
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    fn try_plan_select_sql(sql: &str) -> crate::error::Result<SqlPlan> {
        let mut plans = crate::plan_sql(sql, &Catalog)?;
        assert_eq!(plans.len(), 1, "{sql}: {plans:?}");
        Ok(plans.remove(0))
    }

    fn plan_select_sql(sql: &str) -> SqlPlan {
        try_plan_select_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// The one-row, zero-column relation every non-folded FROM-less SELECT
    /// reads.
    fn is_one_row(plan: &SqlPlan) -> bool {
        matches!(plan, SqlPlan::ConstantResult { columns, .. } if columns.is_empty())
    }

    /// The aggregate of `plan`, through a tail that evaluates its SELECT list.
    fn aggregate_of(plan: &SqlPlan) -> &SqlPlan {
        match plan {
            SqlPlan::Aggregate { .. } => plan,
            SqlPlan::Subquery { input, .. } => aggregate_of(input),
            other => panic!("expected an aggregate, got {other:?}"),
        }
    }

    #[test]
    fn a_plain_select_list_folds_to_its_row() {
        let plan = plan_select_sql("SELECT 1 AS one, 'a' AS letter");
        let SqlPlan::ConstantResult {
            columns, values, ..
        } = &plan
        else {
            panic!("expected ConstantResult, got {plan:?}");
        };
        assert_eq!(columns, &["one", "letter"]);
        assert_eq!(values, &[SqlValue::Int(1), SqlValue::String("a".into())]);
    }

    #[test]
    fn a_true_where_keeps_the_folded_row() {
        let plan = plan_select_sql("SELECT 1 AS one WHERE true");
        assert!(
            matches!(&plan, SqlPlan::ConstantResult { columns, .. } if columns == &["one"]),
            "{plan:?}"
        );
    }

    /// A constant comparison folds at plan time: a true one keeps the folded
    /// row, and a false one filters the constant row.
    #[test]
    fn a_constant_comparison_where_folds() {
        let kept = plan_select_sql("SELECT 1 AS one WHERE 1 = 1 AND 'a' < 'b'");
        assert!(
            matches!(&kept, SqlPlan::ConstantResult { columns, .. } if columns == &["one"]),
            "{kept:?}"
        );
        let dropped = plan_select_sql("SELECT 1 AS one WHERE 2 < 1");
        let SqlPlan::Subquery { input, filters, .. } = &dropped else {
            panic!("expected a filter tail, got {dropped:?}");
        };
        assert!(is_one_row(input), "{input:?}");
        assert_eq!(filters.len(), 1, "{filters:?}");
    }

    /// A WHERE that calls a volatile function folds for this execution only,
    /// so its plan is never cached.
    #[test]
    fn a_volatile_where_is_never_cached() {
        let plan = plan_select_sql("SELECT 1 AS one WHERE now() IS NOT NULL");
        assert!(matches!(plan, SqlPlan::ConstantResult { .. }), "{plan:?}");
        assert_eq!(
            plan.cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
    }

    /// A predicate column is boolean, a NULL one included.
    #[test]
    fn a_predicate_column_casts_to_boolean() {
        let plan = plan_select_sql("SELECT 1 = 1 AS t, 1 = NULL AS n");
        let SqlPlan::ConstantResult {
            values, cast_types, ..
        } = &plan
        else {
            panic!("expected ConstantResult, got {plan:?}");
        };
        assert_eq!(values, &[SqlValue::Bool(true), SqlValue::Null]);
        assert_eq!(
            cast_types,
            &[Some("BOOLEAN".to_string()), Some("BOOLEAN".to_string())]
        );
    }

    #[test]
    fn a_false_or_null_where_filters_the_constant_row() {
        for sql in ["SELECT 1 AS one WHERE false", "SELECT 1 AS one WHERE NULL"] {
            let plan = plan_select_sql(sql);
            let SqlPlan::Subquery {
                input,
                filters,
                projection,
                ..
            } = &plan
            else {
                panic!("{sql}: expected a tail, got {plan:?}");
            };
            assert!(is_one_row(input), "{sql}: {input:?}");
            assert_eq!(filters.len(), 1, "{sql}: {filters:?}");
            assert!(
                matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "one"),
                "{sql}: {projection:?}"
            );
        }
    }

    #[test]
    fn a_non_boolean_where_is_a_datatype_mismatch() {
        for sql in ["SELECT 1 WHERE 2", "SELECT id FROM orders WHERE 2"] {
            match try_plan_select_sql(sql) {
                Err(SqlError::DatatypeMismatch { detail }) => assert_eq!(
                    detail, "argument of WHERE must be type boolean, not type integer",
                    "{sql}"
                ),
                other => panic!("{sql}: expected 42804, got {other:?}"),
            }
        }
    }

    #[test]
    fn an_aggregate_reads_the_constant_row() {
        let plan = plan_select_sql("SELECT count(*), sum(2), max(5), avg(4)");
        let SqlPlan::Aggregate {
            input,
            group_by,
            aggregates,
            ..
        } = &plan
        else {
            panic!("expected Aggregate, got {plan:?}");
        };
        assert!(is_one_row(input), "{input:?}");
        assert!(group_by.is_empty());
        let functions: Vec<&str> = aggregates.iter().map(|a| a.function.as_str()).collect();
        assert_eq!(functions, ["count", "sum", "max", "avg"]);
    }

    #[test]
    fn a_false_where_filters_the_row_below_the_aggregate() {
        let plan = plan_select_sql("SELECT count(*) AS n WHERE false");
        let SqlPlan::Aggregate { input, .. } = &plan else {
            panic!("expected Aggregate, got {plan:?}");
        };
        let SqlPlan::Subquery {
            input: row,
            filters,
            ..
        } = &**input
        else {
            panic!("expected a filter tail, got {input:?}");
        };
        assert!(is_one_row(row), "{row:?}");
        assert_eq!(filters.len(), 1);
    }

    #[test]
    fn having_groups_the_constant_row() {
        let plan = plan_select_sql("SELECT 1 AS one HAVING false");
        let SqlPlan::Aggregate { having, .. } = aggregate_of(&plan) else {
            unreachable!("aggregate_of returns an aggregate");
        };
        assert_eq!(having.len(), 1, "{having:?}");
    }

    #[test]
    fn group_by_groups_the_constant_row() {
        let plan = plan_select_sql("SELECT 1 AS k, count(*) AS n GROUP BY 1");
        let SqlPlan::Aggregate {
            input, group_by, ..
        } = aggregate_of(&plan)
        else {
            unreachable!("aggregate_of returns an aggregate");
        };
        assert!(is_one_row(input), "{input:?}");
        assert_eq!(group_by.len(), 1);
    }

    #[test]
    fn a_computed_item_over_an_aggregate_takes_a_tail() {
        let plan = plan_select_sql("SELECT count(*) + 1 AS n");
        let SqlPlan::Subquery { projection, .. } = &plan else {
            panic!("expected a group-row tail, got {plan:?}");
        };
        assert!(
            matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "n"),
            "{projection:?}"
        );
    }

    #[test]
    fn an_aggregate_beside_a_scalar_subquery_joins_above_the_group() {
        let plan = plan_select_sql("SELECT count(*) AS n, (SELECT max(amount) FROM orders) AS m");
        let SqlPlan::Subquery { input, .. } = &plan else {
            panic!("expected a tail over the joined group, got {plan:?}");
        };
        let SqlPlan::Join {
            left, join_type, ..
        } = &**input
        else {
            panic!("expected a scalar join, got {input:?}");
        };
        assert_eq!(*join_type, JoinType::ScalarCross);
        let SqlPlan::Aggregate { input: row, .. } = &**left else {
            panic!("expected the aggregate below the join, got {left:?}");
        };
        assert!(is_one_row(row), "{row:?}");
    }

    #[test]
    fn an_exists_where_semi_joins_the_constant_row() {
        let plan = plan_select_sql("SELECT 1 AS one WHERE EXISTS (SELECT 1 FROM orders)");
        let SqlPlan::Join {
            left,
            join_type,
            projection,
            ..
        } = &plan
        else {
            panic!("expected a semi join, got {plan:?}");
        };
        assert_eq!(*join_type, JoinType::Semi);
        assert!(is_one_row(left), "{left:?}");
        assert!(
            matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "one"),
            "{projection:?}"
        );
    }

    #[test]
    fn an_aggregate_in_where_or_group_by_is_a_grouping_error() {
        for (sql, clause) in [
            ("SELECT 1 WHERE count(*) > 0", "WHERE"),
            ("SELECT count(*) GROUP BY 1", "GROUP BY"),
        ] {
            match try_plan_select_sql(sql) {
                Err(err) => assert_eq!(err, SqlError::AggregateInClause { clause }, "{sql}"),
                Ok(plan) => panic!("{sql} must not plan, got {plan:?}"),
            }
        }
    }
}
