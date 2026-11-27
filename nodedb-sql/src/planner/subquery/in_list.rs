// SPDX-License-Identifier: Apache-2.0

//! `IN (SELECT ...)` and `NOT IN (SELECT ...)` lowered to semi / anti joins.

use sqlparser::ast::{self, Expr, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::correlated_side::{is_ungrouped_aggregate, single_item};
use super::extract::SubqueryJoin;

/// `x IN (SELECT <aggregate> ...)` as `x = (SELECT <aggregate> ...)`, and
/// `NOT IN` as `<>`, when the subquery is an aggregate with no GROUP BY.
///
/// Such a subquery yields exactly one row, so the IN list holds exactly its
/// value and the comparison gives the same result, NULLs included. The
/// scalar path then decorrelates it. `None` for any other subquery.
///
/// HAVING or a row bound can leave the list empty. An empty `IN` is false,
/// which a NULL comparison also drops, so `IN` still rewrites. An empty
/// `NOT IN` is true, so `NOT IN` keeps its anti join there.
pub(super) fn scalar_comparison(
    outer_expr: &Expr,
    subquery: &ast::Query,
    negated: bool,
    functions: &FunctionRegistry,
) -> Option<Expr> {
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return None;
    };
    if !is_ungrouped_aggregate(select, functions) || single_item(select).is_none() {
        return None;
    }
    let may_be_empty =
        select.having.is_some() || subquery.limit_clause.is_some() || subquery.fetch.is_some();
    if negated && may_be_empty {
        return None;
    }
    Some(Expr::BinaryOp {
        left: Box::new(outer_expr.clone()),
        op: if negated {
            ast::BinaryOperator::NotEq
        } else {
            ast::BinaryOperator::Eq
        },
        right: Box::new(Expr::Subquery(Box::new(subquery.clone()))),
    })
}

/// Try to plan `col IN (SELECT col2 FROM tbl ...)` as a semi/anti join.
///
/// A subquery that reads `outer` joins on its correlation keys beside the
/// value key, see [`super::in_correlated`].
pub(super) fn try_plan_in_subquery(
    outer_expr: &Expr,
    subquery: &ast::Query,
    negated: bool,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<SubqueryJoin>> {
    let Some((outer_col, outer_qualifier)) = outer_operand(outer_expr, outer)? else {
        return Ok(None);
    };
    let outer_field =
        crate::planner::select::qualified_name(outer_qualifier.as_deref(), &outer_col);

    if let Some(join) =
        super::in_correlated::try_plan_correlated_in(super::in_correlated::CorrelatedIn {
            subquery,
            negated,
            outer_col: &outer_col,
            outer_field: &outer_field,
            outer,
            catalog,
            functions,
            temporal,
        })?
    {
        return Ok(Some(join));
    }

    // Plan the inner SELECT.
    let inner_plan = crate::planner::select::plan_query(subquery, catalog, functions, temporal)?;

    // Extract the projected column from the inner plan.
    let inner_col = extract_single_projected_column(subquery)?;

    Ok(Some(SubqueryJoin {
        on: vec![(outer_col, inner_col)],
        outer_fields: vec![outer_field],
        inner_plan,
        // `NOT IN` is null-aware: a NULL on either side makes the predicate
        // unknown, unlike `NOT EXISTS`.
        join_type: if negated {
            JoinType::AntiNullAware
        } else {
            JoinType::Semi
        },
    }))
}

/// The outer column of an IN predicate and the qualifier the outer rows key
/// it by. `None` for an operand that is no column reference.
///
/// The rewrite consumes the whole predicate, so the outer operand never
/// reaches the expression converter. It is checked here or nowhere.
fn outer_operand(
    outer_expr: &Expr,
    outer: &TableScope,
) -> Result<Option<(String, Option<String>)>> {
    match outer_expr {
        Expr::Identifier(ident) => {
            let col = normalize_ident(ident);
            outer.check_name(None, &col)?;
            let qualifier = outer.bare_column_qualifier(&col)?;
            Ok(Some((col, qualifier)))
        }
        Expr::CompoundIdentifier(parts) if parts.len() >= 3 => {
            let qualified: String = parts
                .iter()
                .map(normalize_ident)
                .collect::<Vec<_>>()
                .join(".");
            Err(SqlError::Unsupported {
                detail: format!(
                    "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                ),
            })
        }
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let qualifier = normalize_ident(&parts[0]);
            let col = normalize_ident(&parts[1]);
            outer.check_name(Some(&qualifier), &col)?;
            let row_qualifier = outer.qualified_column_qualifier(&qualifier);
            Ok(Some((col, row_qualifier)))
        }
        _ => Ok(None), // Complex expression, can't rewrite.
    }
}

/// Extract the single column name from a subquery's SELECT list.
///
/// For `SELECT user_id FROM orders`, returns `"user_id"`.
fn extract_single_projected_column(query: &ast::Query) -> Result<String> {
    let select = match &*query.body {
        SetExpr::Select(s) => s,
        _ => {
            return Err(SqlError::Unsupported {
                detail: "subquery must be a simple SELECT".into(),
            });
        }
    };

    if select.projection.len() != 1 {
        return Err(SqlError::Unsupported {
            detail: format!(
                "subquery must select exactly 1 column, got {}",
                select.projection.len()
            ),
        });
    }

    match &select.projection[0] {
        ast::SelectItem::UnnamedExpr(expr) => match expr {
            Expr::Identifier(ident) => Ok(normalize_ident(ident)),
            Expr::CompoundIdentifier(parts) if parts.len() >= 3 => {
                let qualified: String = parts
                    .iter()
                    .map(normalize_ident)
                    .collect::<Vec<_>>()
                    .join(".");
                Err(SqlError::Unsupported {
                    detail: format!(
                        "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                    ),
                })
            }
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => Ok(normalize_ident(&parts[1])),
            _ => Err(SqlError::Unsupported {
                detail: "subquery projection must be a column reference".into(),
            }),
        },
        ast::SelectItem::ExprWithAlias { alias, .. } => Ok(normalize_ident(alias)),
        _ => Err(SqlError::Unsupported {
            detail: "subquery projection must be a column reference".into(),
        }),
    }
}
