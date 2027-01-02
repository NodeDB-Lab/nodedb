// SPDX-License-Identifier: Apache-2.0

//! Top-level query entry: CTE handling and UNION dispatch. ORDER BY and
//! search-trigger detection live in `order_by.rs`; LIMIT / OFFSET application
//! lives in `limit.rs`.

use sqlparser::ast::{Query, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::nested_projection::evaluate_in_nested_rows;
use crate::planner::select::cte_catalog::CteCatalog;
use crate::planner::select::relation_leaf::refuse_leaf_over_statement_relation;
use crate::planner::select::{body_under_column_list, rekey_join_output};
use crate::reserved::check_ast_identifier;
use crate::resolver::derived::{infer_subquery_output, rename_output_columns, rename_star_columns};
use crate::temporal::TemporalScope;
use crate::types::{CtePlan, SqlCatalog, SqlPlan};

/// Plan a SELECT query that produces the statement's result rows.
///
/// Only this SELECT list may hold a Control-Plane-computed item (a sequence
/// accessor over a relation): the Control Plane evaluates the statement's
/// output rows and nothing deeper.
pub fn plan_statement_query(
    query: &Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<SqlPlan> {
    plan_query_at(query, catalog, functions, temporal, true)
}

/// Plan a nested SELECT query: a subquery, CTE body, derived table, INSERT
/// source, or MERGE source. Its SELECT list refuses a sequence accessor over
/// a relation, and its rows carry the value of every item the list evaluates.
pub fn plan_query(
    query: &Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<SqlPlan> {
    plan_nested_arm(query, catalog, functions, temporal).map(evaluate_in_nested_rows)
}

/// Plan one arm of a nested set operation or recursive definition.
///
/// A set operation evaluates the Control-Plane items of each branch over
/// that branch's rows, so an arm keeps them. A recursive definition reads the
/// arm's plan to check its shape only.
pub(crate) fn plan_nested_arm(
    query: &Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<SqlPlan> {
    plan_query_at(query, catalog, functions, temporal, false)
}

/// `query` with its WITH clause removed: the outer query of a CTE.
fn without_with(query: &Query) -> Query {
    Query {
        with: None,
        body: query.body.clone(),
        order_by: query.order_by.clone(),
        limit_clause: query.limit_clause.clone(),
        fetch: query.fetch.clone(),
        locks: query.locks.clone(),
        for_clause: query.for_clause.clone(),
        settings: query.settings.clone(),
        format_clause: query.format_clause.clone(),
        pipe_operators: query.pipe_operators.clone(),
    }
}

/// Plan a SELECT query. `statement_output` says whether its rows are the
/// statement's result; a WITH clause passes it to the outer query only.
fn plan_query_at(
    query: &Query,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
    statement_output: bool,
) -> Result<SqlPlan> {
    if !query.locks.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: "SELECT ... FOR UPDATE / FOR SHARE (including NOWAIT and SKIP LOCKED) \
                     is not supported; use a serializable transaction (BEGIN ... COMMIT) with \
                     retry on SQLSTATE 40001 instead"
                .into(),
        });
    }
    // `ORDER BY ALL` has no key expressions to convert. Every downstream
    // ORDER BY site would drop it and return unsorted rows, so refuse it here.
    if let Some(order_by) = &query.order_by
        && matches!(order_by.kind, sqlparser::ast::OrderByKind::All(_))
    {
        return Err(SqlError::FeatureNotSupported {
            detail: "ORDER BY ALL is not supported; list the sort columns explicitly".into(),
        });
    }
    // Handle CTEs (WITH clause).
    if let Some(with) = &query.with
        && with.recursive
    {
        // The recursive planner reads exactly one definition.
        if with.cte_tables.len() > 1 {
            return Err(SqlError::FeatureNotSupported {
                detail: "WITH RECURSIVE supports one definition per statement".into(),
            });
        }
        let recursive =
            crate::planner::cte::plan_recursive_cte(query, catalog, functions, temporal)?;
        refuse_leaf_over_statement_relation(&recursive, catalog)?;
        let Some(cte) = with.cte_tables.first() else {
            return Ok(recursive);
        };
        // The recursive plan answers the CTE itself. The outer query reads it
        // by name, as it reads a plain `WITH` definition, so its SELECT list,
        // WHERE, ORDER BY and LIMIT apply to the recursion's rows. The
        // recursion's output shape is not known to the planner here, so any
        // column name resolves against it.
        let name = check_ast_identifier(&cte.alias.name)?;
        let cte_catalog = CteCatalog::open(catalog, &name);
        let outer = plan_query_at(
            &without_with(query),
            &cte_catalog,
            functions,
            temporal,
            statement_output,
        )?;
        return Ok(SqlPlan::Cte(CtePlan {
            definitions: vec![(name, rekey_join_output(recursive))],
            outer: Box::new(outer),
        }));
    }
    // Non-recursive CTEs: plan each CTE subquery and the outer query.
    if let Some(with) = &query.with
        && !with.cte_tables.is_empty()
    {
        let inner_query = without_with(query);

        // Plan each CTE subquery and infer the relation it exposes. A
        // definition reads the definitions before it, as in PostgreSQL:
        // `WITH c AS (...), d AS (SELECT ... FROM c)`.
        let mut definitions = Vec::new();
        let mut relations = Vec::new();
        let mut stars = Vec::new();
        let mut mixed = Vec::new();
        for cte in &with.cte_tables {
            let name = check_ast_identifier(&cte.alias.name)?;
            crate::resolver::derived::check_materialized_column_aliases(
                catalog,
                &name,
                cte.alias.columns.len(),
            )?;
            let declared: Vec<String> = cte
                .alias
                .columns
                .iter()
                .map(|column| check_ast_identifier(&column.name))
                .collect::<Result<_>>()?;
            let earlier = CteCatalog {
                inner: catalog,
                relations: relations.clone(),
                stars: stars.clone(),
                mixed: mixed.clone(),
            };
            let cte_plan = plan_query(&cte.query, &earlier, functions, temporal)?;
            let (info, output) = infer_subquery_output(
                &earlier,
                &name,
                &cte.query,
                Some(&cte_plan),
                functions,
                temporal,
            )?;
            // The outer query reads the body by its output names.
            let body = body_under_column_list(cte_plan, &name, &output, &declared)?;
            definitions.push((name.clone(), body));
            if output.mixed {
                mixed.push(name.clone());
            }
            stars.push((name.clone(), rename_star_columns(output.columns, &declared)));
            relations.push((name, rename_output_columns(info, &declared)));
        }

        // Build CTE-aware catalog so the outer query can reference CTE names.
        let cte_catalog = CteCatalog {
            inner: catalog,
            relations,
            stars,
            mixed,
        };
        let outer = plan_query_at(
            &inner_query,
            &cte_catalog,
            functions,
            temporal,
            statement_output,
        )?;

        return Ok(SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(outer),
        }));
    }

    // Handle UNION.
    match &*query.body {
        SetExpr::Select(select) => super::search::plan_select_query(
            query,
            select,
            catalog,
            functions,
            temporal,
            statement_output,
        ),
        SetExpr::SetOperation {
            op,
            left,
            right,
            set_quantifier,
        } => {
            let plan = crate::planner::union::plan_set_operation(
                crate::planner::union::SetOperation {
                    op,
                    left,
                    right,
                    quantifier: set_quantifier,
                },
                catalog,
                functions,
                temporal,
                statement_output,
            )?;
            crate::planner::select::set_tail::apply_set_tail(
                plan, query, catalog, functions, temporal,
            )
        }
        SetExpr::Update(inner_stmt) if statement_output => {
            refuse_dml_outer_query_clauses(query, "UPDATE")?;
            crate::valid_time::refuse_temporal_clause_on(inner_stmt, temporal)?;
            let plans = crate::planner::dml::plan_update(inner_stmt, catalog)?;
            single_dml_plan(plans, "UPDATE")
        }
        SetExpr::Delete(inner_stmt) if statement_output => {
            refuse_dml_outer_query_clauses(query, "DELETE")?;
            crate::valid_time::refuse_temporal_clause_on(inner_stmt, temporal)?;
            let plans = crate::planner::dml::plan_delete(inner_stmt, catalog)?;
            single_dml_plan(plans, "DELETE")
        }
        SetExpr::Merge(inner_stmt) if statement_output => {
            refuse_dml_outer_query_clauses(query, "MERGE")?;
            crate::valid_time::refuse_temporal_clause_on(inner_stmt, temporal)?;
            let plans = crate::planner::merge::plan_merge(inner_stmt, catalog)?;
            single_dml_plan(plans, "MERGE")
        }
        SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Insert(_) | SetExpr::Merge(_) => {
            Err(SqlError::Unsupported {
                detail: "data-modifying statement (INSERT/UPDATE/DELETE/MERGE) is not allowed in \
                         a subquery or CTE"
                    .into(),
            })
        }
        _ => Err(SqlError::Unsupported {
            detail: format!("query body type: {}", query.body),
        }),
    }
}

fn refuse_dml_outer_query_clauses(query: &Query, statement: &str) -> Result<()> {
    if query.order_by.is_some()
        || query.limit_clause.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(SqlError::Unsupported {
            detail: format!(
                "outer query clauses (ORDER BY / LIMIT / FOR / FETCH) are not supported on WITH ... {statement}"
            ),
        });
    }
    Ok(())
}

fn single_dml_plan(mut plans: Vec<SqlPlan>, statement: &str) -> Result<SqlPlan> {
    if plans.len() == 1
        && let Some(plan) = plans.pop()
    {
        return Ok(plan);
    }
    Err(SqlError::Unsupported {
        detail: format!(
            "WITH ... {statement} must produce a single plan, got {}",
            plans.len()
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::super::fixtures::plan_select_sql;
    use crate::types::*;
    #[test]
    fn aggregate_subquery_join_filters_input_before_aggregation() {
        let plan = plan_select_sql(
            "SELECT AVG(price) FROM products WHERE category IN (SELECT DISTINCT category FROM products WHERE qty > 100)",
        );

        let SqlPlan::Aggregate { input, .. } = plan else {
            panic!("expected aggregate plan");
        };

        let SqlPlan::Join {
            left,
            join_type,
            on,
            ..
        } = *input
        else {
            panic!("expected semi-join below aggregate");
        };

        assert_eq!(join_type, JoinType::Semi);
        assert_eq!(on, vec![("category".into(), "category".into())]);
        assert!(matches!(*left, SqlPlan::Scan { .. }));
    }

    /// `NOT IN (subquery)` plans the null-aware anti join, so the executor
    /// applies SQL's NULL rules. `NOT EXISTS` keeps the plain anti join.
    #[test]
    fn not_in_subquery_plans_a_null_aware_anti_join() {
        let plan = plan_select_sql(
            "SELECT category FROM products WHERE category NOT IN (SELECT category FROM products WHERE qty > 100)",
        );
        let SqlPlan::Join { join_type, on, .. } = plan else {
            panic!("expected anti join");
        };
        assert_eq!(join_type, JoinType::AntiNullAware);
        assert_eq!(join_type.as_str(), "anti_null_aware");
        assert_eq!(on, vec![("category".into(), "category".into())]);
    }

    #[test]
    fn scalar_subquery_defers_projection_until_after_join_filter() {
        let plan = plan_select_sql(
            "SELECT user_id FROM orders WHERE amount > (SELECT AVG(amount) FROM orders)",
        );

        let SqlPlan::Join {
            left,
            projection,
            filters,
            ..
        } = plan
        else {
            panic!("expected join plan");
        };

        let SqlPlan::Scan {
            projection: scan_projection,
            ..
        } = *left
        else {
            panic!("expected scan on join left");
        };

        assert!(scan_projection.is_empty(), "scan projected too early");
        assert_eq!(projection.len(), 1);
        match &projection[0] {
            Projection::Column(name) => assert_eq!(name, "user_id"),
            other => panic!("expected user_id projection, got {other:?}"),
        }
        assert!(
            !filters.is_empty(),
            "scalar comparison should stay post-join"
        );
    }

    /// A WHERE scalar subquery plans a scalar cross join. A FROM `CROSS JOIN`
    /// keeps the plain cross join. Both lower to the same physical name.
    #[test]
    fn scalar_subquery_plans_a_scalar_cross_join() {
        let plan = plan_select_sql(
            "SELECT user_id FROM orders WHERE amount > (SELECT AVG(amount) FROM orders)",
        );
        let SqlPlan::Join { join_type, on, .. } = plan else {
            panic!("expected join plan");
        };
        assert_eq!(join_type, JoinType::ScalarCross);
        assert_eq!(join_type.as_str(), "cross");
        assert!(on.is_empty());

        let plan = plan_select_sql("SELECT o.amount FROM orders o CROSS JOIN users u");
        let SqlPlan::Join { join_type, .. } = plan else {
            panic!("expected join plan");
        };
        assert_eq!(join_type, JoinType::Cross);
    }

    /// The comparison reads the scalar's value under the subquery's working
    /// qualifier, which no strict column declares and no user column can
    /// name.
    #[test]
    fn scalar_value_resolves_over_a_strict_relation() {
        for sql in [
            "SELECT * FROM articles WHERE views > (SELECT max(a.views) FROM articles a)",
            "SELECT * FROM articles a JOIN articles b ON a.id = b.id \
             WHERE a.views > (SELECT min(c.views) FROM articles c)",
        ] {
            let SqlPlan::Join {
                join_type, filters, ..
            } = plan_select_sql(sql)
            else {
                panic!("expected join plan: {sql}");
            };
            assert_eq!(join_type, JoinType::ScalarCross, "{sql}");
            let rendered = format!("{filters:?}");
            assert!(
                rendered.contains("table: Some(\"\\0\\0scalar_0_"),
                "{sql}: {rendered}"
            );
            assert!(
                rendered.contains("name: \"\\0\\0scalar_value\""),
                "{sql}: {rendered}"
            );
        }
    }

    /// Under an aggregate the scalar cross join sits below the aggregate and
    /// holds the comparison, so WHERE drops rows before they are counted.
    #[test]
    fn aggregate_scalar_subquery_compares_before_aggregation() {
        let plan = plan_select_sql(
            "SELECT count(*) AS n FROM orders WHERE amount > (SELECT AVG(amount) FROM orders)",
        );
        let SqlPlan::Aggregate { input, .. } = plan else {
            panic!("expected aggregate plan");
        };
        let SqlPlan::Join {
            left,
            join_type,
            filters,
            ..
        } = *input
        else {
            panic!("expected scalar cross join below aggregate");
        };
        assert_eq!(join_type, JoinType::ScalarCross);
        assert!(!filters.is_empty(), "comparison must run on joined rows");
        let SqlPlan::Scan {
            filters: scan_filters,
            ..
        } = *left
        else {
            panic!("expected scan on join left");
        };
        assert!(scan_filters.is_empty(), "comparison left in the scan");
    }

    #[test]
    fn chained_join_preserves_qualified_on_keys() {
        let plan = plan_select_sql(
            "SELECT d.name, t.tag, p.theme \
             FROM docs d \
             LEFT JOIN tags t ON d.id = t.doc_id \
             INNER JOIN user_prefs p ON d.id = p.key",
        );

        let SqlPlan::Join { left, on, .. } = plan else {
            panic!("expected outer join plan");
        };
        assert_eq!(on, vec![("d.id".into(), "p.key".into())]);

        let SqlPlan::Join { on: inner_on, .. } = *left else {
            panic!("expected nested left join");
        };
        assert_eq!(inner_on, vec![("d.id".into(), "t.doc_id".into())]);
    }

    #[test]
    fn more_than_one_recursive_definition_is_refused() {
        let err = super::super::fixtures::try_plan_select_sql(
            "WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 3), \
             b(m) AS (SELECT 1) SELECT n FROM a",
        )
        .expect_err("two definitions under WITH RECURSIVE");
        let crate::error::SqlError::FeatureNotSupported { detail } = err else {
            panic!("expected FeatureNotSupported, got {err:?}");
        };
        assert_eq!(
            detail,
            "WITH RECURSIVE supports one definition per statement"
        );
    }
}
