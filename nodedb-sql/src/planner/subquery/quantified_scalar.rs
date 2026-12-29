// SPDX-License-Identifier: Apache-2.0

//! Expression-position quantified subqueries (`<lhs> <op> ANY|SOME|ALL (SELECT ...)`).
//!
//! When a quantified subquery sits inside a `SELECT` list, `CASE`, `OR`, `IS FALSE`,
//! `HAVING`, or another non-conjunct expression, it evaluates to a SQL 3-valued
//! boolean rather than directly semi/anti-filtering rows.
//!
//! Lowering strategy:
//! - Reject `scalar <op> ANY|ALL (subquery)` when the subquery projects an `ARRAY`
//!   or `VECTOR` expression so the runtime evaluator never flattens nested arrays.
//! - Uncorrelated subqueries alias the inner expression, isolate working columns,
//!   aggregate rows with `array_agg`, join via `JoinType::ScalarCross`, and replace
//!   `right` with `COALESCE("<qual>"."<scalar_value>", ARRAY[])` so 0 rows evaluate
//!   to an empty array (`false` for `ANY`/`SOME`, `true` for `ALL` even if `lhs` is
//!   `NULL`) while `[NULL]` remains `[NULL]`.
//! - Correlated subqueries reuse `split_correlation`:
//!   - Row / grouped / `LIMIT 1` inner shapes group by correlation keys, isolate
//!     working columns, aggregate with `array_agg`, join via `JoinType::ScalarLeft`,
//!     and apply `COALESCE(..., ARRAY[])`.
//!   - Ungrouped aggregate inner shapes keep empty-group and `HAVING` semantics by
//!     evaluating `ARRAY[<value>]` (or `ARRAY[]` when `HAVING` rejects a group) and
//!     falling back on unmatched outer rows via `scalar_present_key`.

use std::ops::ControlFlow;

use sqlparser::ast::{self, Expr, SetExpr, VisitMut, VisitorMut};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::select::convert_projection;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::binary_ops::convert_binary_op;
use crate::types::{AggregateExpr, BinaryOp, JoinType, SqlCatalog, SqlExpr, SqlPlan, SqlValue};

use super::correlate::{SubqueryForm, split_correlation};
use super::correlated_side::{
    corr_key, group_by_correlation, keyed_item, refuse_cross_key_shapes, refuse_fetch, side_field,
    side_keys, side_query, side_select, single_item,
};
use super::empty_group::{EmptyGroupValue, empty_group_value, literal_expr};
use super::extract::SubqueryJoin;
use super::in_correlated::in_value_key;
use super::in_list::{alias_in_item, isolate_working_columns};
use super::quantified_type_guard::reject_scalar_over_array_or_vector;
use super::scalar::{
    ScalarSubqueryResult, qualified_side, scalar_value_key, scalar_value_qualifier,
};
use super::scalar_correlated::{
    Shape, absent_reads, count_star, first_row_order, scalar_present_key, shape_of, unspellable,
};

/// Inputs for planning an expression-position quantified subquery.
pub(crate) struct QuantifiedScalarQuery<'a> {
    pub left: &'a Expr,
    pub form: SubqueryForm,
    pub subquery: &'a ast::Query,
    pub index: usize,
    pub outer: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// Plan the subquery operand of `<left> <op> ANY|SOME|ALL (subquery)` as a
/// scalar join whose replacement expression evaluates to a SQL array.
pub(super) fn try_plan_quantified_scalar(
    args: QuantifiedScalarQuery<'_>,
) -> Result<ScalarSubqueryResult> {
    let QuantifiedScalarQuery {
        left,
        form,
        subquery,
        index,
        outer,
        catalog,
        functions,
        temporal,
    } = args;

    reject_scalar_over_array_or_vector(left, form, subquery, outer, catalog, functions, temporal)?;

    let qualifier = scalar_value_qualifier(index, subquery);
    if let Some(correlated) = try_plan_correlated_quantified(
        subquery, form, &qualifier, outer, catalog, functions, temporal,
    )? {
        return Ok(correlated);
    }

    let inner_val_key = in_value_key();
    let out_val_key = scalar_value_key();
    let aliased = alias_in_item(subquery, &inner_val_key, form)?;
    let inner_plan = crate::planner::select::plan_query(&aliased, catalog, functions, temporal)?;
    let inner_plan = isolate_working_columns(inner_plan, std::slice::from_ref(&inner_val_key));
    let agg_plan = array_agg_plan(inner_plan, Vec::new(), inner_val_key, out_val_key.clone());

    Ok(ScalarSubqueryResult {
        join: SubqueryJoin {
            on: Vec::new(),
            outer_fields: Vec::new(),
            inner_plan: qualified_side(&qualifier, agg_plan),
            join_type: JoinType::ScalarCross,
            condition: None,
        },
        replacement_expr: coalesce_empty_array(side_field(&qualifier, &out_val_key)),
        qualifier,
    })
}

/// If `expr` is `<left> <op> ANY|SOME|ALL (subquery)`, plan its subquery via
/// [`try_plan_quantified_scalar`], mutate its right operand in-place to the
/// replacement array expression, and return the resulting join and qualifier.
/// Leaves `expr.left` intact so callers visiting the AST still descend into it.
pub(super) fn rewrite_quantified_operand(
    expr: &mut Expr,
    index: usize,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<ScalarSubqueryResult>> {
    match expr {
        Expr::InSubquery {
            expr: left,
            subquery,
            negated,
        } => {
            let form = if *negated {
                SubqueryForm::All
            } else {
                SubqueryForm::Any
            };
            let planned = try_plan_quantified_scalar(QuantifiedScalarQuery {
                left,
                form,
                subquery,
                index,
                outer,
                catalog,
                functions,
                temporal,
            })?;
            let left_owned = left.clone();
            let replacement = Box::new(planned.replacement_expr.clone());
            *expr = if *negated {
                Expr::AllOp {
                    left: left_owned,
                    compare_op: ast::BinaryOperator::NotEq,
                    right: replacement,
                }
            } else {
                Expr::AnyOp {
                    left: left_owned,
                    compare_op: ast::BinaryOperator::Eq,
                    right: replacement,
                    is_some: false,
                }
            };
            return Ok(Some(planned));
        }
        Expr::Exists { subquery, negated } => {
            let SetExpr::Select(select) = &*subquery.body else {
                return Err(SqlError::Unsupported {
                    detail: "EXISTS over a set operation (UNION / INTERSECT / EXCEPT) \
                             is not supported; wrap the set operation in a derived table and select from that"
                        .into(),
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
            let nested = body.local_scope.clone().nested_in(outer.clone());
            convert_projection(&select.projection, &nested)?;

            let one = Expr::Value(ast::Value::Number("1".into(), false).into());
            let mut rewritten_subquery = subquery.as_ref().clone();
            if let SetExpr::Select(sel) = &mut *rewritten_subquery.body {
                sel.projection = vec![ast::SelectItem::UnnamedExpr(one.clone())];
            }
            let form = if *negated {
                SubqueryForm::All
            } else {
                SubqueryForm::Any
            };
            let planned = try_plan_quantified_scalar(QuantifiedScalarQuery {
                left: &one,
                form,
                subquery: &rewritten_subquery,
                index,
                outer,
                catalog,
                functions,
                temporal,
            })?;
            let replacement = Box::new(planned.replacement_expr.clone());
            *expr = if *negated {
                Expr::AllOp {
                    left: Box::new(one),
                    compare_op: ast::BinaryOperator::NotEq,
                    right: replacement,
                }
            } else {
                Expr::AnyOp {
                    left: Box::new(one),
                    compare_op: ast::BinaryOperator::Eq,
                    right: replacement,
                    is_some: false,
                }
            };
            return Ok(Some(planned));
        }
        _ => {}
    }

    let (left, compare_op, right, form) = match expr {
        Expr::AnyOp {
            left,
            compare_op,
            right,
            is_some,
        } => (
            &**left,
            compare_op,
            &mut **right,
            if *is_some {
                SubqueryForm::Some
            } else {
                SubqueryForm::Any
            },
        ),
        Expr::AllOp {
            left,
            compare_op,
            right,
        } => (&**left, compare_op, &mut **right, SubqueryForm::All),
        _ => return Ok(None),
    };
    let Some(subquery) = super::quantified::unwrap_subquery(right) else {
        return Ok(None);
    };
    let op = convert_binary_op(compare_op)?;
    if !matches!(
        op,
        BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
    ) {
        return Err(SqlError::Unsupported {
            detail: format!("{} operator requires a comparison operator", form.label()),
        });
    }
    let planned = try_plan_quantified_scalar(QuantifiedScalarQuery {
        left,
        form,
        subquery,
        index,
        outer,
        catalog,
        functions,
        temporal,
    })?;
    *right = planned.replacement_expr.clone();
    Ok(Some(planned))
}

/// What [`rewrite_quantified_exprs`] does with a scalar subquery it meets.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScalarSubqueries {
    /// Join it, and read its value in its place.
    Join,
    /// Leave it for the caller to refuse.
    Leave,
}

/// Rewrite every `ANY`/`SOME`/`ALL (subquery)` in `expr` outside nested
/// subqueries (`query_depth == 0`) via [`rewrite_quantified_operand`],
/// appending each generated join and working qualifier to `joins` /
/// `qualifiers`. `scalars` says whether a scalar subquery joins too.
pub(crate) fn rewrite_quantified_exprs(
    expr: &mut Expr,
    first_index: usize,
    scalars: ScalarSubqueries,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<(Vec<SubqueryJoin>, Vec<String>)> {
    struct Walker<'a> {
        first_index: usize,
        scalars: ScalarSubqueries,
        outer: &'a TableScope,
        catalog: &'a dyn SqlCatalog,
        functions: &'a FunctionRegistry,
        temporal: crate::TemporalScope,
        query_depth: usize,
        joins: Vec<SubqueryJoin>,
        qualifiers: Vec<String>,
        error: Option<SqlError>,
    }

    impl VisitorMut for Walker<'_> {
        type Break = ();

        fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
            self.query_depth += 1;
            ControlFlow::Continue(())
        }

        fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
            self.query_depth = self.query_depth.saturating_sub(1);
            ControlFlow::Continue(())
        }

        fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if self.query_depth != 0 {
                return ControlFlow::Continue(());
            }
            let index = self.first_index + self.joins.len();
            match rewrite_quantified_operand(
                expr,
                index,
                self.outer,
                self.catalog,
                self.functions,
                self.temporal,
            ) {
                Ok(Some(planned)) => {
                    self.joins.push(planned.join);
                    self.qualifiers.push(planned.qualifier);
                    return ControlFlow::Continue(());
                }
                Ok(None) => {}
                Err(error) => {
                    self.error = Some(error);
                    return ControlFlow::Break(());
                }
            }
            let Expr::Subquery(subquery) = &*expr else {
                return ControlFlow::Continue(());
            };
            if self.scalars == ScalarSubqueries::Leave {
                return ControlFlow::Continue(());
            }
            match super::scalar::try_plan_scalar_subquery(
                subquery,
                index,
                self.outer,
                self.catalog,
                self.functions,
                self.temporal,
            ) {
                Ok(Some(scalar)) => {
                    self.joins.push(scalar.join);
                    self.qualifiers.push(scalar.qualifier);
                    *expr = Expr::Nested(Box::new(scalar.replacement_expr));
                    ControlFlow::Continue(())
                }
                Ok(None) => ControlFlow::Continue(()),
                Err(error) => {
                    self.error = Some(error);
                    ControlFlow::Break(())
                }
            }
        }
    }

    let mut walker = Walker {
        first_index,
        scalars,
        outer,
        catalog,
        functions,
        temporal,
        query_depth: 0,
        joins: Vec::new(),
        qualifiers: Vec::new(),
        error: None,
    };
    let _ = VisitMut::visit(expr, &mut walker);
    if let Some(error) = walker.error {
        return Err(error);
    }
    Ok((walker.joins, walker.qualifiers))
}

fn try_plan_correlated_quantified(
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
fn array_agg_plan(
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

fn coalesce_empty_array(expr: Expr) -> Expr {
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

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::types::*;
    use crate::valid_time::test_catalog::{Catalog, plan};

    fn col_with_raw(
        name: &str,
        data_type: SqlDataType,
        is_primary_key: bool,
        raw_type: Option<&str>,
    ) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: raw_type.map(str::to_string),
            int_width: None,
            float_width: None,
        }
    }

    fn test_catalog() -> Catalog {
        Catalog(vec![
            CollectionInfo {
                name: "t".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col_with_raw("id", SqlDataType::String, true, None),
                    col_with_raw("n", SqlDataType::Int64, false, None),
                    col_with_raw("tags", SqlDataType::Json, false, Some("ARRAY")),
                    col_with_raw("vec", SqlDataType::Vector(3), false, Some("VECTOR(3)")),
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
            },
            CollectionInfo {
                name: "s".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col_with_raw("id", SqlDataType::String, true, None),
                    col_with_raw("n", SqlDataType::Int64, false, None),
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
            },
        ])
    }

    #[test]
    fn rejects_scalar_comparing_against_array_or_vector_subquery() {
        let cat = test_catalog();
        for sql in [
            "SELECT 1 = ANY (SELECT tags FROM t)",
            "SELECT 1 = ALL (SELECT vec FROM t)",
            "SELECT 1 = ANY (SELECT ARRAY[1, 2])",
            "SELECT id FROM s WHERE n = ANY (SELECT tags FROM t)",
            "SELECT id FROM s WHERE id = 'a' OR n = ANY (SELECT vec FROM t)",
        ] {
            let err = plan(sql, &cat).expect_err(sql);
            assert!(
                matches!(err, SqlError::DatatypeMismatch { .. }),
                "expected DatatypeMismatch for `{sql}`, got {err:?}"
            );
        }
        // Array LHS compared with Array subquery projection is valid.
        assert!(
            plan("SELECT ARRAY['x'] = ANY (SELECT tags FROM t)", &cat).is_ok(),
            "array LHS vs array subquery projection should be permitted"
        );
    }

    #[test]
    fn uncorrelated_and_correlated_lower_via_scalar_join() {
        let cat = test_catalog();
        let uncorr = plan("SELECT n = ANY (SELECT n FROM s) AS hit FROM t", &cat)
            .expect("uncorrelated SELECT-list ANY");
        let SqlPlan::Subquery { input, .. } = uncorr else {
            panic!("expected Subquery tail, got {uncorr:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarCross,
                ..
            }
        ));

        let corr = plan(
            "SELECT n = ALL (SELECT n FROM s WHERE s.id = t.id) AS hit FROM t",
            &cat,
        )
        .expect("correlated SELECT-list ALL");
        let SqlPlan::Subquery { input, .. } = corr else {
            panic!("expected Subquery tail, got {corr:?}");
        };
        assert!(matches!(
            *input,
            SqlPlan::Join {
                join_type: JoinType::ScalarLeft,
                ..
            }
        ));
    }
}
