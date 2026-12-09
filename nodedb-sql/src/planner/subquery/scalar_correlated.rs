// SPDX-License-Identifier: Apache-2.0

//! Correlated scalar subqueries: `x < (SELECT ... WHERE inner = outer)`.
//!
//! The inner query plans once, decorrelated. Each correlation column is
//! projected under a working key, and a scalar left join attaches each
//! outer row's value by those keys. The join refuses an outer row with two
//! or more values (SQLSTATE `21000`) and attaches NULL to one with none.
//!
//! The inner shape decides how the value is computed per key:
//! - An ungrouped aggregate groups by the correlation columns. An outer
//!   row with no inner rows reads the aggregate's empty-input value.
//! - A grouped query also groups by the correlation columns. An outer row
//!   with no group reads NULL.
//! - A row query projects the value beside the correlation columns.
//! - `ORDER BY ... LIMIT 1` keeps the first row per key with `DISTINCT ON`.

use sqlparser::ast::{self, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::correlate::{CorrelatedBody, SubqueryForm, split_correlation};
use super::correlated_side::{
    group_by_correlation, is_grouped, is_ungrouped_aggregate, keyed_item, query_bounds,
    refuse_cross_key_shapes, refuse_fetch, side_field, side_keys, side_query, side_select,
    single_item,
};
use super::empty_group::{EmptyGroupValue, empty_group_value, literal_expr};
use super::extract::SubqueryJoin;
use super::scalar::{ScalarSubqueryResult, qualified_side, scalar_value_key};

/// The name inside the working key that marks a present group.
const SCALAR_PRESENT_COLUMN: &str = "scalar_present";

/// The working key that is non-NULL in every row of an aggregate side. A
/// NULL there marks an outer row whose key matched no group.
pub(crate) fn scalar_present_key() -> String {
    format!(
        "{}{SCALAR_PRESENT_COLUMN}",
        nodedb_query::working_field::WORKING_FIELD_MARK
    )
}

/// What planning a correlated scalar subquery reads.
pub(super) struct CorrelatedScalar<'a> {
    pub subquery: &'a ast::Query,
    /// The working qualifier the joined row keys the value under.
    pub qualifier: &'a str,
    pub outer: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// How the inner query computes its value per correlation key.
pub(super) enum Shape {
    /// An aggregate with no GROUP BY: one value per key, and an empty-input
    /// value for a key with no rows.
    Aggregate,
    /// A query with its own GROUP BY: one row per group and key.
    Grouped,
    /// A row query: one row per inner row.
    Rows,
    /// `[ORDER BY ...] LIMIT 1` over rows: the first row per key.
    FirstRow,
}

/// Plan a correlated scalar subquery as a scalar left join. `None` when
/// the subquery reads no outer column, or is no plain SELECT.
pub(super) fn try_plan_correlated(
    args: CorrelatedScalar<'_>,
) -> Result<Option<ScalarSubqueryResult>> {
    let CorrelatedScalar {
        subquery,
        qualifier,
        outer,
        catalog,
        functions,
        temporal,
    } = args;
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return Ok(None);
    };
    if subquery.with.is_some() {
        return Ok(None);
    }
    let Some((value, alias)) = single_item(select) else {
        return Ok(None);
    };
    let body = split_correlation(
        select,
        outer,
        SubqueryForm::Scalar,
        catalog,
        functions,
        temporal,
    )?;
    if !body.is_correlated() {
        return Ok(None);
    }
    refuse_cross_key_shapes(select, SubqueryForm::Scalar)?;
    refuse_fetch(subquery, SubqueryForm::Scalar)?;
    let shape = shape_of(subquery, select, functions)?;

    let value_key = scalar_value_key();
    let present_key = scalar_present_key();
    let (inner_query, empty_value_expr) = match shape {
        Shape::Aggregate => {
            // HAVING decides per group whether the value exists. A group it
            // drops reads NULL, as an empty subquery result does.
            let value = match &select.having {
                Some(having) => case_when(having.clone(), value),
                None => value,
            };
            let mut inner = side_select(
                select,
                &body,
                vec![
                    keyed_item(value.clone(), &value_key),
                    keyed_item(count_star(), &present_key),
                ],
            );
            inner.having = None;
            group_by_correlation(&mut inner, &body, SubqueryForm::Scalar)?;
            (side_query(subquery, inner), Some(value))
        }
        Shape::Grouped => {
            let mut inner = side_select(select, &body, vec![keyed_item(value, &value_key)]);
            group_by_correlation(&mut inner, &body, SubqueryForm::Scalar)?;
            (side_query(subquery, inner), None)
        }
        Shape::Rows => {
            let inner = side_select(select, &body, vec![keyed_item(value, &value_key)]);
            (side_query(subquery, inner), None)
        }
        Shape::FirstRow => {
            let mut inner = side_select(select, &body, vec![keyed_item(value.clone(), &value_key)]);
            inner.distinct = Some(ast::Distinct::On(body.inner_columns.clone()));
            let mut query = side_query(subquery, inner);
            query.order_by = Some(first_row_order(subquery, &body, &value, alias.as_ref()));
            (query, None)
        }
    };
    let inner_plan =
        crate::planner::select::plan_query(&inner_query, catalog, functions, temporal)?;

    let value_ref = side_field(qualifier, &value_key);
    let replacement_expr = match empty_value_expr {
        None => value_ref,
        Some(expr) => match empty_group_value(&expr, functions) {
            Some(EmptyGroupValue::Value(SqlValue::Null)) => value_ref,
            Some(EmptyGroupValue::Value(default)) => {
                let literal = literal_expr(&default).ok_or_else(|| unspellable(&default))?;
                absent_reads(side_field(qualifier, &present_key), literal, value_ref)
            }
            Some(EmptyGroupValue::RuntimeExpr(empty_expr)) => {
                absent_reads(side_field(qualifier, &present_key), *empty_expr, value_ref)
            }
            None => {
                return Err(SqlError::FeatureNotSupported {
                    detail: "a correlated scalar subquery whose value over no rows cannot be \
                             computed at plan time is not supported; the value over an empty \
                             group must fold to a constant"
                        .into(),
                });
            }
        },
    };

    Ok(Some(ScalarSubqueryResult {
        join: SubqueryJoin {
            on: side_keys(&body),
            outer_fields: body.outer_fields.clone(),
            inner_plan: qualified_side(qualifier, inner_plan),
            join_type: JoinType::ScalarLeft,
            condition: None,
        },
        replacement_expr,
        qualifier: qualifier.to_string(),
    }))
}

/// The shape of the correlated scalar `query`, or a refusal for a row bound
/// no shape keeps per outer row.
pub(super) fn shape_of(
    query: &ast::Query,
    select: &ast::Select,
    functions: &FunctionRegistry,
) -> Result<Shape> {
    let (limit, offset) = query_bounds(query)?;
    let grouped = is_grouped(select);
    let aggregate = is_ungrouped_aggregate(select, functions);
    match (limit, offset) {
        (None, 0) => Ok(if aggregate {
            Shape::Aggregate
        } else if grouped {
            Shape::Grouped
        } else {
            Shape::Rows
        }),
        (Some(1), 0) if !aggregate && !grouped => Ok(Shape::FirstRow),
        _ => Err(SqlError::FeatureNotSupported {
            detail: "LIMIT or OFFSET inside a correlated scalar subquery is supported only as \
                     [ORDER BY ...] LIMIT 1 over the rows of a query with no aggregate and no \
                     GROUP BY"
                .into(),
        }),
    }
}

/// The ORDER BY of a first-row side: every correlation column, then the
/// subquery's own keys. A key naming the value by its alias or by position
/// 1 orders by the value expression, since the value item takes a working
/// alias.
pub(super) fn first_row_order(
    query: &ast::Query,
    body: &CorrelatedBody,
    value: &ast::Expr,
    alias: Option<&ast::Ident>,
) -> ast::OrderBy {
    let alias = alias.map(normalize_ident);
    let mut keys: Vec<ast::OrderByExpr> = body
        .inner_columns
        .iter()
        .map(|column| ast::OrderByExpr {
            expr: column.clone(),
            options: ast::OrderByOptions {
                sort: None,
                nulls_first: None,
            },
            with_fill: None,
        })
        .collect();
    if let Some(ast::OrderBy {
        kind: ast::OrderByKind::Expressions(own),
        ..
    }) = &query.order_by
    {
        keys.extend(own.iter().map(|key| {
            let names_value = match &key.expr {
                ast::Expr::Identifier(ident) => {
                    alias.as_deref() == Some(normalize_ident(ident).as_str())
                }
                ast::Expr::Value(v) => {
                    matches!(&v.value, ast::Value::Number(n, _) if n.as_str() == "1")
                }
                _ => false,
            };
            ast::OrderByExpr {
                expr: if names_value {
                    value.clone()
                } else {
                    key.expr.clone()
                },
                ..key.clone()
            }
        }));
    }
    ast::OrderBy {
        kind: ast::OrderByKind::Expressions(keys),
        interpolate: None,
    }
}

/// `CASE WHEN <condition> THEN <value> END`.
fn case_when(condition: ast::Expr, value: ast::Expr) -> ast::Expr {
    ast::Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![ast::CaseWhen {
            condition,
            result: value,
        }],
        else_result: None,
    }
}

/// `CASE WHEN <present> IS NULL THEN <default> ELSE <value> END`: the value
/// a scalar reads, with `default` for an outer row that matched no group.
pub(super) fn absent_reads(present: ast::Expr, default: ast::Expr, value: ast::Expr) -> ast::Expr {
    ast::Expr::Case {
        case_token: ast::helpers::attached_token::AttachedToken::empty(),
        end_token: ast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: vec![ast::CaseWhen {
            condition: ast::Expr::IsNull(Box::new(present)),
            result: default,
        }],
        else_result: Some(Box::new(value)),
    }
}

/// `count(*)`, the presence marker of an aggregate side. It is at least 1
/// in every group.
pub(super) fn count_star() -> ast::Expr {
    ast::Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new("count")]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)],
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

pub(super) fn unspellable(value: &SqlValue) -> SqlError {
    SqlError::FeatureNotSupported {
        detail: format!(
            "a correlated scalar subquery whose value over no rows is {value:?} is not \
             supported; that value has no literal form a comparison reads"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The presence key is a working key, apart from the value key.
    #[test]
    fn the_presence_key_is_a_working_key() {
        let key = scalar_present_key();
        assert!(nodedb_query::working_field::is_working_field(&key));
        assert_ne!(key, scalar_value_key());
    }

    #[test]
    fn correlated_empty_group_division_by_zero_defers_to_runtime_case() {
        use crate::catalog::SqlCatalogError;
        use crate::temporal::TemporalScope;
        use nodedb_types::DatabaseId;
        use sqlparser::ast::Statement;

        struct Cat;
        impl SqlCatalog for Cat {
            fn get_collection(
                &self,
                _: DatabaseId,
                name: &str,
            ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
                let col = |n: &str| ColumnInfo {
                    name: n.into(),
                    data_type: SqlDataType::Int64,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                };
                Ok(match name {
                    "outer_t" | "inner_t" => Some(CollectionInfo {
                        name: name.into(),
                        engine: EngineType::DocumentStrict,
                        columns: vec![col("k"), col("v")],
                        primary_key: Some("k".into()),
                        has_auto_tier: false,
                        indexes: Vec::new(),
                        bitemporal: false,
                        primary: nodedb_types::PrimaryEngine::Document,
                        vector_primary: None,
                        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                        open_schema: false,
                        text_indexes: None,
                        vector_indexes: None,
                    }),
                    _ => None,
                })
            }
        }

        let stmts = crate::parser::statement::parse_sql(
            "SELECT k, (SELECT 1 / count(*) FROM inner_t WHERE inner_t.k = outer_t.k) AS r FROM outer_t",
        )
        .expect("parse");
        let Statement::Query(query) = &stmts[0] else {
            panic!("expected query");
        };
        let plan = crate::planner::select::plan_query(
            query,
            &Cat,
            &FunctionRegistry::new(),
            TemporalScope::default(),
        )
        .expect("plan must defer 1 / count(*) instead of returning FeatureNotSupported");
        let inner_join = match &plan {
            SqlPlan::Subquery { input, .. } => input.as_ref(),
            other => other,
        };
        match inner_join {
            SqlPlan::Join {
                join_type,
                condition,
                ..
            } => {
                assert_eq!(*join_type, JoinType::ScalarLeft);
                assert!(
                    condition.is_none(),
                    "preserve condition: None on subquery join"
                );
            }
            other => panic!("expected ScalarLeft Join, got {other:?}"),
        }
    }
}
