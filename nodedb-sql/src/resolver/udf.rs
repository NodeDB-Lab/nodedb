// SPDX-License-Identifier: Apache-2.0

//! User-defined SQL function lookup and AST-level inline expansion.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;

use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::catalog::UserFunctionDef;
use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::resolver::expr::convert_expr;
use crate::types::SqlExpr;

const MAX_UDF_DEPTH: usize = 8;

thread_local! {
    static ACTIVE_UDFS: RefCell<Option<HashMap<String, UserFunctionDef>>> =
        const { RefCell::new(None) };
    static UDF_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Replace the current thread's active user-defined SQL function table.
/// Passing an empty vector clears the table so stale functions never leak.
pub fn set_active_user_functions(defs: Vec<UserFunctionDef>) {
    ACTIVE_UDFS.with(|cell| {
        if defs.is_empty() {
            *cell.borrow_mut() = None;
        } else {
            let map = defs
                .into_iter()
                .map(|def| (def.name.to_ascii_lowercase(), def))
                .collect();
            *cell.borrow_mut() = Some(map);
        }
    });
}

/// Look up an active user-defined SQL function by name (case-insensitive).
pub fn lookup_user_function(name: &str) -> Option<UserFunctionDef> {
    let key = name.to_ascii_lowercase();
    ACTIVE_UDFS.with(|cell| {
        cell.borrow()
            .as_ref()
            .and_then(|map| map.get(&key).cloned())
    })
}

struct DepthGuard;

impl DepthGuard {
    fn enter(name: &str) -> Result<Self> {
        let cur = UDF_DEPTH.with(Cell::get);
        if cur >= MAX_UDF_DEPTH {
            return Err(SqlError::Unsupported {
                detail: format!(
                    "UDF recursion depth exceeded maximum of {MAX_UDF_DEPTH} calling '{name}'"
                ),
            });
        }
        UDF_DEPTH.with(|d| d.set(cur + 1));
        Ok(Self)
    }
}

impl Drop for DepthGuard {
    fn drop(&mut self) {
        UDF_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
    }
}

/// Expand a call to a user-defined SQL function by parsing its body in a
/// parameter-only scope and substituting argument AST nodes directly.
pub fn resolve_udf_call(def: &UserFunctionDef, arg_exprs: Vec<SqlExpr>) -> Result<SqlExpr> {
    if arg_exprs.len() != def.params.len() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "function {}() expects {} argument(s), got {}",
                def.name,
                def.params.len(),
                arg_exprs.len()
            ),
        });
    }

    let _guard = DepthGuard::enter(&def.name)?;

    let trimmed = def.body_sql.trim().trim_end_matches(';').trim();
    let expr_str = match (trimmed.get(..6), trimmed.get(6..)) {
        (Some(head), Some(rest))
            if head.eq_ignore_ascii_case("SELECT") && rest.starts_with(char::is_whitespace) =>
        {
            rest.trim()
        }
        _ => trimmed,
    };

    let select_sql = format!("SELECT {expr_str}");
    let normalized = crate::parser::pg16_literals::normalize_sql_for_parser(&select_sql)?;
    let stmts =
        Parser::parse_sql(&PostgreSqlDialect {}, &normalized).map_err(|e| SqlError::Parse {
            detail: format!("failed to parse body of function '{}': {e}", def.name),
        })?;
    let body_ast = match stmts.into_iter().next() {
        Some(sqlparser::ast::Statement::Query(query)) => match *query.body {
            sqlparser::ast::SetExpr::Select(select) => match select.projection.into_iter().next() {
                Some(sqlparser::ast::SelectItem::UnnamedExpr(e))
                | Some(sqlparser::ast::SelectItem::ExprWithAlias { expr: e, .. }) => e,
                _ => {
                    return Err(SqlError::Parse {
                        detail: format!("function '{}' body has no expression", def.name),
                    });
                }
            },
            _ => {
                return Err(SqlError::Parse {
                    detail: format!("function '{}' body must be a SELECT expression", def.name),
                });
            }
        },
        _ => {
            return Err(SqlError::Parse {
                detail: format!("function '{}' body must be a SELECT expression", def.name),
            });
        }
    };

    // Convert in a parameter-only scope (`Unchecked`) so outer-query columns
    // cannot be captured or shadow parameter names.
    let converted = convert_expr(&body_ast, &ColumnScope::Unchecked)?;

    let bindings: HashMap<String, SqlExpr> = def
        .params
        .iter()
        .map(|p| p.to_ascii_lowercase())
        .zip(arg_exprs)
        .collect();

    Ok(substitute_params(converted, &bindings))
}

fn substitute_params(expr: SqlExpr, bindings: &HashMap<String, SqlExpr>) -> SqlExpr {
    match expr {
        SqlExpr::Column { table: None, name } => {
            if let Some(arg) = bindings.get(&name.to_ascii_lowercase()) {
                arg.clone()
            } else {
                SqlExpr::Column { table: None, name }
            }
        }
        SqlExpr::Column { table, name } => SqlExpr::Column { table, name },
        SqlExpr::Literal(v) => SqlExpr::Literal(v),
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: Box::new(substitute_params(*left, bindings)),
            op,
            right: Box::new(substitute_params(*right, bindings)),
        },
        SqlExpr::UnaryOp { op, expr } => SqlExpr::UnaryOp {
            op,
            expr: Box::new(substitute_params(*expr, bindings)),
        },
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => SqlExpr::Function {
            name,
            args: args
                .into_iter()
                .map(|a| substitute_params(a, bindings))
                .collect(),
            distinct,
        },
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => SqlExpr::Case {
            operand: operand.map(|o| Box::new(substitute_params(*o, bindings))),
            when_then: when_then
                .into_iter()
                .map(|(w, t)| {
                    (
                        substitute_params(w, bindings),
                        substitute_params(t, bindings),
                    )
                })
                .collect(),
            else_expr: else_expr.map(|e| Box::new(substitute_params(*e, bindings))),
        },
        SqlExpr::Cast { expr, to_type } => SqlExpr::Cast {
            expr: Box::new(substitute_params(*expr, bindings)),
            to_type,
        },
        SqlExpr::Subquery(plan) => SqlExpr::Subquery(plan),
        SqlExpr::Wildcard => SqlExpr::Wildcard,
        SqlExpr::IsNull { expr, negated } => SqlExpr::IsNull {
            expr: Box::new(substitute_params(*expr, bindings)),
            negated,
        },
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => SqlExpr::InList {
            expr: Box::new(substitute_params(*expr, bindings)),
            list: list
                .into_iter()
                .map(|i| substitute_params(i, bindings))
                .collect(),
            negated,
        },
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => SqlExpr::Between {
            expr: Box::new(substitute_params(*expr, bindings)),
            low: Box::new(substitute_params(*low, bindings)),
            high: Box::new(substitute_params(*high, bindings)),
            negated,
        },
        SqlExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => SqlExpr::Like {
            expr: Box::new(substitute_params(*expr, bindings)),
            pattern: Box::new(substitute_params(*pattern, bindings)),
            escape,
            negated,
            case_insensitive,
        },
        SqlExpr::ArrayLiteral(items) => SqlExpr::ArrayLiteral(
            items
                .into_iter()
                .map(|i| substitute_params(i, bindings))
                .collect(),
        ),
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => SqlExpr::QuantifiedCompare {
            left: Box::new(substitute_params(*left, bindings)),
            op,
            all,
            right: Box::new(substitute_params(*right, bindings)),
        },
    }
}
