// SPDX-License-Identifier: Apache-2.0

//! `EXISTS` / `NOT EXISTS` lowered to a semi / anti join.
//!
//! The inner query becomes the build side. Each AND-ed equality that links an
//! outer relation to an inner one becomes a probe key; every other conjunct
//! stays a local predicate on the inner scan.

use std::ops::ControlFlow;

use sqlparser::ast::{self, SetExpr, VisitMut, VisitorMut};

use crate::aggregate_walk::{extract_aggregates, is_aggregate_call};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{InputColumns, resolve_select_aliases};
use crate::planner::ast_helpers::rebuild_and_expr;
use crate::planner::group_key_bind::require_grouped_columns;
use crate::planner::select::{convert_projection, plan_query};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::*;

use super::correlate::{CorrelatedBody, SubqueryForm, split_correlation};
use super::correlated_side::{
    group_by_correlation, is_grouped, is_ungrouped_aggregate, query_bounds,
    refuse_cross_key_shapes, refuse_fetch, side_keys, side_query, side_select,
};
use super::empty_group::{EmptyGroupValue, empty_group_value};
use super::extract::SubqueryJoin;

const SET_OPERATION: &str = "EXISTS over a set operation (UNION / INTERSECT / EXCEPT) \
     is not supported; wrap the set operation in a derived table and select from that";

/// Plan `EXISTS (SELECT ... )` as a semi join, `NOT EXISTS` as an anti join.
///
/// `outer` is the enclosing query's scope. The inner FROM clause resolves
/// nested inside it, so a qualifier naming no inner relation reaches the outer
/// query instead of erroring as an unknown relation.
pub(super) fn plan_exists_subquery(
    subquery: &ast::Query,
    negated: bool,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SubqueryJoin> {
    if let Some(with) = &subquery.with
        && !with.cte_tables.is_empty()
    {
        if with.recursive {
            let inner_plan = plan_query(subquery, catalog, functions, temporal)?;
            return Ok(SubqueryJoin {
                on: Vec::new(),
                outer_fields: Vec::new(),
                inner_plan,
                join_type: exists_join_type(negated),
                condition: None,
            });
        }
        let mut definitions = Vec::with_capacity(with.cte_tables.len());
        let mut relations = Vec::with_capacity(with.cte_tables.len());
        let mut stars = Vec::with_capacity(with.cte_tables.len());
        let mut mixed = Vec::new();
        for cte in &with.cte_tables {
            let name = crate::reserved::check_ast_identifier(&cte.alias.name)?;
            crate::resolver::derived::check_materialized_column_aliases(
                catalog,
                &name,
                cte.alias.columns.len(),
            )?;
            let declared: Vec<String> = cte
                .alias
                .columns
                .iter()
                .map(|column| crate::reserved::check_ast_identifier(&column.name))
                .collect::<Result<_>>()?;
            let earlier = crate::planner::select::CteCatalog {
                inner: catalog,
                relations: relations.clone(),
                stars: stars.clone(),
                mixed: mixed.clone(),
            };
            let cte_plan = plan_query(&cte.query, &earlier, functions, temporal)?;
            let (info, output) = crate::resolver::derived::infer_subquery_output(
                &earlier,
                &name,
                &cte.query,
                Some(&cte_plan),
                functions,
                temporal,
            )?;
            definitions.push((
                name.clone(),
                crate::planner::select::body_under_column_list(
                    cte_plan, &name, &output, &declared,
                )?,
            ));
            if output.mixed {
                mixed.push(name.clone());
            }
            stars.push((
                name.clone(),
                crate::resolver::derived::rename_star_columns(output.columns, &declared),
            ));
            relations.push((
                name,
                crate::resolver::derived::rename_output_columns(info, &declared),
            ));
        }
        let cte_catalog = crate::planner::select::CteCatalog {
            inner: catalog,
            relations,
            stars,
            mixed,
        };
        let mut stripped = subquery.clone();
        stripped.with = None;
        let mut join =
            plan_exists_subquery(&stripped, negated, outer, &cte_catalog, functions, temporal)?;
        join.inner_plan = SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(join.inner_plan),
        });
        return Ok(join);
    }

    let SetExpr::Select(select) = &*subquery.body else {
        return Err(SqlError::Unsupported {
            detail: SET_OPERATION.into(),
        });
    };

    let body = split_correlation(
        select,
        outer,
        SubqueryForm::Exists,
        catalog,
        functions,
        temporal,
    )?;

    // A correlated EXISTS evaluates per outer row. A global OFFSET cannot skip
    // rows per correlation group without per-group ranking; FETCH cannot bound
    // per outer row either. A positive LIMIT with no OFFSET tests at least one
    // match per group, which gives the same result with no global LIMIT (leaving
    // a global LIMIT 1 would drop matches for every other outer row). LIMIT 0
    // always matches zero rows globally and per group.
    let (correlated_limit, drop_positive_limit) = if body.is_correlated() {
        refuse_fetch(subquery, SubqueryForm::Exists)?;
        let (limit, offset) = query_bounds(subquery)?;
        if offset > 0 {
            return Err(SqlError::FeatureNotSupported {
                detail: "OFFSET inside EXISTS that reads the outer query is not supported".into(),
            });
        }
        (limit, limit.is_some_and(|n| n >= 1))
    } else {
        (None, false)
    };

    // EXISTS discards the projected values. The conversion still runs so a
    // column the inner SELECT list names but no relation declares is rejected.
    let nested = body.local_scope.clone().nested_in(outer.clone());
    convert_projection(&select.projection, &nested)?;

    if body.is_correlated() && is_ungrouped_aggregate(select, functions) {
        return plan_correlated_ungrouped_aggregate_exists(
            subquery,
            select,
            &body,
            &nested,
            negated,
            correlated_limit,
            catalog,
            functions,
            temporal,
        );
    }

    if body.is_correlated() && is_grouped(select) {
        return plan_correlated_grouped_exists(
            subquery,
            select,
            &body,
            negated,
            drop_positive_limit,
            catalog,
            functions,
            temporal,
        );
    }

    let inner_plan = plan_local_query(
        subquery,
        select,
        body.local_conjuncts,
        drop_positive_limit,
        catalog,
        functions,
        temporal,
    )?;

    Ok(SubqueryJoin {
        on: body.on,
        outer_fields: body.outer_fields,
        inner_plan,
        join_type: exists_join_type(negated),
        condition: None,
    })
}

fn exists_join_type(negated: bool) -> JoinType {
    if negated {
        JoinType::Anti
    } else {
        JoinType::Semi
    }
}

/// Substitute SELECT-list aliases in a HAVING clause. An input column or a
/// plain column GROUP BY key of the subquery wins over an alias of that name.
fn resolve_having_aliases(
    having: &ast::Expr,
    select: &ast::Select,
    body: &CorrelatedBody,
    functions: &FunctionRegistry,
) -> ast::Expr {
    let keys: Vec<SqlExpr> = match &select.group_by {
        ast::GroupByExpr::Expressions(exprs, _) => exprs
            .iter()
            .filter_map(|expr| match expr {
                ast::Expr::Identifier(ident) => Some(SqlExpr::Column {
                    table: None,
                    name: crate::parser::normalize::normalize_ident(ident),
                }),
                _ => None,
            })
            .collect(),
        ast::GroupByExpr::All(_) => Vec::new(),
    };
    resolve_select_aliases(
        having,
        &select.projection,
        functions,
        Some(&InputColumns {
            scope: &body.local_scope,
            group_by: &keys,
        }),
    )
}

/// Plan a correlated `EXISTS` over an ungrouped aggregate (`SELECT count(*) ...`
/// or `... HAVING ...` with no `GROUP BY`).
///
/// Over an empty correlation group, an ungrouped aggregate emits one row before
/// HAVING (`count` = 0, other aggregates = NULL). When HAVING accepts that empty
/// group (or HAVING is absent), `EXISTS` is true for unmatched outer rows and
/// false only for matched outer groups whose HAVING rejects them (`Anti` join
/// with complemented HAVING). When HAVING rejects the empty group, `EXISTS`
/// holds iff a matched group satisfies HAVING (`Semi` join with HAVING intact).
#[allow(clippy::too_many_arguments)]
fn plan_correlated_ungrouped_aggregate_exists(
    subquery: &ast::Query,
    select: &ast::Select,
    body: &CorrelatedBody,
    nested: &TableScope,
    negated: bool,
    limit: Option<usize>,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SubqueryJoin> {
    refuse_cross_key_shapes(select, SubqueryForm::Exists)?;
    validate_ungrouped_exists_projection(select, &body.local_scope, nested, functions)?;

    let resolved_having = select
        .having
        .as_ref()
        .map(|h| resolve_having_aliases(h, select, body, functions));

    if limit == Some(0) {
        let mut inner = side_select(select, body, Vec::new());
        inner.having = resolved_having;
        group_by_correlation(&mut inner, body, SubqueryForm::Exists)?;
        let mut inner_query = side_query(subquery, inner);
        inner_query.limit_clause = subquery.limit_clause.clone();
        let inner_plan = plan_query(&inner_query, catalog, functions, temporal)?;
        return Ok(SubqueryJoin {
            on: side_keys(body),
            outer_fields: body.outer_fields.clone(),
            inner_plan,
            join_type: exists_join_type(negated),
            condition: None,
        });
    }

    let (join_type, inner_having) = match resolved_having {
        None => (exists_join_type(!negated), Some(boolean_literal(false))),
        Some(having) => match empty_group_value(&having, functions) {
            Some(EmptyGroupValue::Value(SqlValue::Bool(true))) => {
                (exists_join_type(!negated), Some(not_true_case(having)))
            }
            Some(EmptyGroupValue::Value(SqlValue::Bool(false) | SqlValue::Null)) => {
                (exists_join_type(negated), Some(having))
            }
            Some(EmptyGroupValue::Value(_)) => (exists_join_type(negated), Some(having)),
            Some(EmptyGroupValue::RuntimeExpr(_)) | None => {
                return Err(SqlError::FeatureNotSupported {
                    detail: "a correlated EXISTS over an aggregate with a HAVING clause whose \
                             value over no rows cannot be computed at plan time is not supported"
                        .into(),
                });
            }
        },
    };

    let mut inner = side_select(select, body, Vec::new());
    inner.having = inner_having;
    group_by_correlation(&mut inner, body, SubqueryForm::Exists)?;
    let inner_plan = plan_query(&side_query(subquery, inner), catalog, functions, temporal)?;

    Ok(SubqueryJoin {
        on: side_keys(body),
        outer_fields: body.outer_fields.clone(),
        inner_plan,
        join_type,
        condition: None,
    })
}

/// Plan a correlated `EXISTS` that already has a `GROUP BY`.
#[allow(clippy::too_many_arguments)]
fn plan_correlated_grouped_exists(
    subquery: &ast::Query,
    select: &ast::Select,
    body: &CorrelatedBody,
    negated: bool,
    drop_positive_limit: bool,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SubqueryJoin> {
    refuse_cross_key_shapes(select, SubqueryForm::Exists)?;
    let mut inner = side_select(select, body, Vec::new());
    inner.having = select
        .having
        .as_ref()
        .map(|h| resolve_having_aliases(h, select, body, functions));
    group_by_correlation(&mut inner, body, SubqueryForm::Exists)?;
    let mut inner_query = side_query(subquery, inner);
    if !drop_positive_limit {
        inner_query.limit_clause = subquery.limit_clause.clone();
    }
    let inner_plan = plan_query(&inner_query, catalog, functions, temporal)?;

    Ok(SubqueryJoin {
        on: side_keys(body),
        outer_fields: body.outer_fields.clone(),
        inner_plan,
        join_type: exists_join_type(negated),
        condition: None,
    })
}

/// Validate the SELECT list of an ungrouped aggregate `EXISTS` subquery before
/// its projection is simplified: forbid stars, ungrouped inner columns outside
/// aggregate calls, and invalid/nested aggregate calls.
fn validate_ungrouped_exists_projection(
    select: &ast::Select,
    local_scope: &TableScope,
    nested: &TableScope,
    functions: &FunctionRegistry,
) -> Result<()> {
    for item in &select.projection {
        let expr = match item {
            ast::SelectItem::Wildcard(_) | ast::SelectItem::QualifiedWildcard(..) => {
                return Err(SqlError::UngroupedColumn { column: "*".into() });
            }
            ast::SelectItem::UnnamedExpr(expr)
            | ast::SelectItem::ExprWithAlias { expr, .. }
            | ast::SelectItem::ExprWithAliases { expr, .. } => expr,
        };
        extract_aggregates(expr, "", functions, nested)?;
        let mut stripped = expr.clone();
        let _ = stripped.visit(&mut NullAggregates {
            functions,
            query_depth: 0,
        });
        let converted = convert_expr(&stripped, &ColumnScope::Relations(nested))?;
        require_grouped_columns(&converted, &[], &[], local_scope)?;
    }
    Ok(())
}

struct NullAggregates<'a> {
    functions: &'a FunctionRegistry,
    query_depth: u32,
}

impl VisitorMut for NullAggregates<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<()> {
        if self.query_depth == 0
            && let ast::Expr::Function(f) = expr
            && is_aggregate_call(f, self.functions)
        {
            *expr = ast::Expr::Value(ast::Value::Null.into());
        }
        ControlFlow::Continue(())
    }
}

fn boolean_literal(value: bool) -> ast::Expr {
    ast::Expr::Value(ast::Value::Boolean(value).into())
}

/// `CASE WHEN (<expr>) THEN FALSE ELSE TRUE END` — true iff `<expr>` evaluates
/// to `FALSE` or `NULL`.
fn not_true_case(expr: ast::Expr) -> ast::Expr {
    ast::Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![ast::CaseWhen {
            condition: expr,
            result: boolean_literal(false),
        }],
        else_result: Some(Box::new(boolean_literal(true))),
    }
}

/// Plan the inner query carrying only its local predicates.
///
/// Plain scans widen the projection to `*` so the join probe always has every
/// correlation key column. Aggregate and grouped queries preserve their
/// projection so aggregation semantics (e.g. an ungrouped aggregate returning
/// one row over an empty input) and `HAVING` / ungrouped-star rules hold.
fn plan_local_query(
    subquery: &ast::Query,
    select: &ast::Select,
    local_conjuncts: Vec<ast::Expr>,
    drop_positive_limit: bool,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SqlPlan> {
    let mut inner_select = select.clone();
    if !is_ungrouped_aggregate(select, functions) && !is_grouped(select) {
        inner_select.projection = vec![ast::SelectItem::Wildcard(
            ast::WildcardAdditionalOptions::default(),
        )];
    }
    inner_select.selection = if local_conjuncts.is_empty() {
        None
    } else {
        Some(rebuild_and_expr(local_conjuncts))
    };

    let mut inner_query = subquery.clone();
    *inner_query.body = SetExpr::Select(Box::new(inner_select));
    if drop_positive_limit {
        inner_query.limit_clause = None;
    }
    plan_query(&inner_query, catalog, functions, temporal)
}
