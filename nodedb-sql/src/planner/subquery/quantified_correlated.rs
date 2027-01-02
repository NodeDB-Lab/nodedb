// SPDX-License-Identifier: Apache-2.0

//! Correlated quantified-subquery planning and array-aggregation AST helpers
//! split out of `quantified_scalar.rs`.

use sqlparser::ast::{self, Expr, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::TableScope;
use crate::types::{AggregateExpr, JoinType, SqlCatalog, SqlExpr, SqlPlan, SqlValue};

use super::correlate::{SubqueryForm, split_correlation};
use super::correlated_side::{
    corr_key, group_by_correlation, keyed_item, refuse_cross_key_shapes, refuse_fetch, side_field,
    side_keys, side_query, side_select, single_item,
};
use super::empty_group::{EmptyGroupValue, empty_group_value, literal_expr};
use super::extract::SubqueryJoin;
use super::in_correlated::in_value_key;
use super::in_list::isolate_working_columns;
use super::scalar::{ScalarSubqueryResult, qualified_side, scalar_value_key};
use super::scalar_correlated::{
    Shape, absent_reads, count_star, first_row_order, scalar_present_key, shape_of, unspellable,
};

pub(super) fn try_plan_correlated_quantified(
    subquery: &ast::Query,
    form: SubqueryForm,
    qualifier: &str,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<ScalarSubqueryResult>> {
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return Ok(None);
    };
    if subquery.with.is_some() {
        return Ok(None);
    }
    let Some((value, alias)) = single_item(select) else {
        return Ok(None);
    };
    let body = split_correlation(select, outer, form, catalog, functions, temporal)?;
    if !body.is_correlated() {
        return Ok(None);
    }
    refuse_cross_key_shapes(select, form)?;
    refuse_fetch(subquery, form)?;
    let shape = shape_of(subquery, select, functions)?;

    let out_val_key = scalar_value_key();
    if matches!(shape, Shape::Aggregate) {
        let present_key = scalar_present_key();
        let projected = match &select.having {
            Some(having) => case_when_array_or_empty(having.clone(), value.clone()),
            None => ast_array(vec![value.clone()]),
        };
        let empty_arr_expr = empty_aggregate_array(&value, select.having.as_ref(), functions)?;
        let mut inner = side_select(
            select,
            &body,
            vec![
                keyed_item(projected, &out_val_key),
                keyed_item(count_star(), &present_key),
            ],
        );
        inner.having = None;
        group_by_correlation(&mut inner, &body, form)?;
        let inner_plan = crate::planner::select::plan_query(
            &side_query(subquery, inner),
            catalog,
            functions,
            temporal,
        )?;
        let replacement_expr = absent_reads(
            side_field(qualifier, &present_key),
            empty_arr_expr,
            side_field(qualifier, &out_val_key),
        );
        return Ok(Some(ScalarSubqueryResult {
            join: SubqueryJoin {
                on: side_keys(&body),
                outer_fields: body.outer_fields,
                inner_plan: qualified_side(qualifier, inner_plan),
                join_type: JoinType::ScalarLeft,
                condition: None,
            },
            replacement_expr,
            qualifier: qualifier.to_string(),
        }));
    }

    let inner_val_key = in_value_key();
    let inner_query = match shape {
        Shape::Grouped => {
            let mut inner = side_select(select, &body, vec![keyed_item(value, &inner_val_key)]);
            group_by_correlation(&mut inner, &body, form)?;
            side_query(subquery, inner)
        }
        Shape::Rows => {
            let inner = side_select(select, &body, vec![keyed_item(value, &inner_val_key)]);
            side_query(subquery, inner)
        }
        Shape::FirstRow => {
            let mut inner = side_select(
                select,
                &body,
                vec![keyed_item(value.clone(), &inner_val_key)],
            );
            inner.distinct = Some(ast::Distinct::On(body.inner_columns.clone()));
            let mut query = side_query(subquery, inner);
            query.order_by = Some(first_row_order(subquery, &body, &value, alias.as_ref()));
            query
        }
        Shape::Aggregate => unreachable!("handled above"),
    };
    let inner_plan =
        crate::planner::select::plan_query(&inner_query, catalog, functions, temporal)?;
    let corr_count = body.on.len();
    let mut working_cols: Vec<String> = (0..corr_count).map(corr_key).collect();
    working_cols.push(inner_val_key.clone());
    let inner_plan = isolate_working_columns(inner_plan, &working_cols);
    let group_by: Vec<SqlExpr> = (0..corr_count)
        .map(|i| SqlExpr::Column {
            table: None,
            name: corr_key(i),
        })
        .collect();
    let agg_plan = array_agg_plan(inner_plan, group_by, inner_val_key, out_val_key.clone());

    Ok(Some(ScalarSubqueryResult {
        join: SubqueryJoin {
            on: side_keys(&body),
            outer_fields: body.outer_fields,
            inner_plan: qualified_side(qualifier, agg_plan),
            join_type: JoinType::ScalarLeft,
            condition: None,
        },
        replacement_expr: coalesce_empty_array(side_field(qualifier, &out_val_key)),
        qualifier: qualifier.to_string(),
    }))
}

/// Build `GROUP BY group_by` aggregate computing `array_agg(inner_val_key) AS out_val_key`.
pub(super) fn array_agg_plan(
    input: SqlPlan,
    group_by: Vec<SqlExpr>,
    inner_val_key: String,
    out_val_key: String,
) -> SqlPlan {
    SqlPlan::Aggregate {
        input: Box::new(input),
        group_by,
        group_by_aliases: Vec::new(),
        output_order: Vec::new(),
        aggregates: vec![AggregateExpr {
            function: "array_agg".into(),
            args: vec![SqlExpr::Column {
                table: None,
                name: inner_val_key,
            }],
            alias: out_val_key,
            distinct: false,
            grouping_col_index: None,
            filter_text: None,
            arg_text: None,
        }],
        having: Vec::new(),
        limit: crate::planner::aggregate::AGGREGATE_NO_LIMIT,
        grouping_sets: None,
        sort_keys: Vec::new(),
    }
}

/// Fold the array returned by an empty group (or empty `HAVING` check) in a
/// correlated ungrouped-aggregate subquery.
fn empty_aggregate_array(
    value: &Expr,
    having: Option<&Expr>,
    functions: &FunctionRegistry,
) -> Result<Expr> {
    match having {
        None => Ok(ast_array(vec![empty_val_expr(value, functions)?])),
        Some(having_expr) => match empty_group_value(having_expr, functions) {
            Some(EmptyGroupValue::Value(SqlValue::Bool(false) | SqlValue::Null)) => {
                Ok(ast_array(Vec::new()))
            }
            Some(EmptyGroupValue::Value(SqlValue::Bool(true))) => {
                Ok(ast_array(vec![empty_val_expr(value, functions)?]))
            }
            Some(EmptyGroupValue::RuntimeExpr(cond)) => Ok(case_when_array_or_empty(
                *cond,
                empty_val_expr(value, functions)?,
            )),
            Some(EmptyGroupValue::Value(_)) => Err(SqlError::DatatypeMismatch {
                detail: "argument of HAVING must be type boolean".into(),
            }),
            None => Err(unfoldable_empty_group()),
        },
    }
}

fn empty_val_expr(value: &Expr, functions: &FunctionRegistry) -> Result<Expr> {
    match empty_group_value(value, functions) {
        Some(EmptyGroupValue::Value(default)) => {
            literal_expr(&default).ok_or_else(|| unspellable(&default))
        }
        Some(EmptyGroupValue::RuntimeExpr(expr)) => Ok(*expr),
        None => Err(unfoldable_empty_group()),
    }
}

fn unfoldable_empty_group() -> SqlError {
    SqlError::FeatureNotSupported {
        detail: "a correlated scalar subquery whose value over no rows cannot be computed at plan \
                 time is not supported; the value over an empty group must fold to a constant"
            .into(),
    }
}

fn ast_array(elem: Vec<Expr>) -> Expr {
    Expr::Array(ast::Array { elem, named: true })
}

fn case_when_array_or_empty(condition: Expr, elem: Expr) -> Expr {
    Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![ast::CaseWhen {
            condition,
            result: ast_array(vec![elem]),
        }],
        else_result: Some(Box::new(ast_array(Vec::new()))),
    }
}

pub(super) fn coalesce_empty_array(expr: Expr) -> Expr {
    Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new("coalesce")]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)),
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast_array(Vec::new()))),
            ],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}
