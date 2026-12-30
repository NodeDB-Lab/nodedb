// SPDX-License-Identifier: BUSL-1.1

//! Expression evaluation helpers for the statement executor.
//!
//! Evaluates SQL expressions and converts results to Rust types (bool, i64,
//! nodedb_types::Value). Used by ASSIGN, IF/WHILE conditions, FOR bounds,
//! and OUT parameter capture.
//!
//! Uses sqlparser for expression parsing and a simple tree-walk evaluator
//! for constant expressions.

use std::collections::HashMap;

use nodedb_query::{Edge, EvalError, Truth};
use rust_decimal::prelude::ToPrimitive;

#[path = "eval_ops.rs"]
mod eval_ops;

use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

const MAX_UDF_EVAL_DEPTH: usize = 8;

type EvalCtx<'a> = (&'a SharedState, DatabaseId, TenantId);

/// Signal from constant-expression evaluation that a `/` or `%` reached a
/// zero divisor.
///
/// Kept local to this module — the procedural executor's constant folder is
/// a separate, sqlparser-based tree-walk evaluator with no dependency on
/// `nodedb_query` (whose own `EvalError::DivisionByZero`, from the
/// DataFusion-backed row-expression evaluator, covers a different code path
/// entirely). Every other `None`-folding case (unknown
/// identifiers, unsupported operators, overflow, non-finite float results)
/// is unaffected and keeps folding to `Ok(None)` — see `try_eval_constant`,
/// `evaluate_to_value`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum ConstEvalError {
    #[error("division by zero")]
    DivisionByZero,
    #[error("function {0}() does not exist")]
    UndefinedFunction(String),
    #[error("{0}")]
    FunctionEval(String),
    /// An expression form this evaluator cannot read. It is refused: a NULL
    /// in its place is stored as if the statement had computed it.
    #[error("cannot evaluate '{expr}': {cause}")]
    Unsupported { expr: String, cause: String },
}

impl From<ConstEvalError> for crate::Error {
    fn from(e: ConstEvalError) -> Self {
        match e {
            ConstEvalError::DivisionByZero => Self::DivisionByZero,
            ConstEvalError::UndefinedFunction(name) => Self::PlanError {
                detail: format!("function {name}() does not exist"),
            },
            ConstEvalError::FunctionEval(detail) => Self::PlanError { detail },
            unsupported @ ConstEvalError::Unsupported { .. } => Self::PlanError {
                detail: unsupported.to_string(),
            },
        }
    }
}

/// Evaluate a SQL boolean condition.
///
/// Fast path for constant TRUE/FALSE/1/0/NULL. Falls back to constant
/// expression evaluation for arithmetic/comparison.
pub async fn evaluate_condition(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    condition_sql: &str,
) -> crate::Result<bool> {
    if let Some(result) = crate::control::trigger::try_eval_simple_condition(condition_sql) {
        return Ok(result);
    }

    let ctx = Some((state, database_id, tenant_id));
    let truth = match try_eval_constant_with_ctx(condition_sql, ctx, &HashMap::new(), 0)? {
        Some(nodedb_types::Value::Bool(b)) => Truth::from_bool(b),
        Some(nodedb_types::Value::Null) => Truth::Unknown,
        Some(nodedb_types::Value::Integer(i)) => Truth::from_bool(i != 0),
        Some(nodedb_types::Value::Decimal(d)) => Truth::from_bool(!d.is_zero()),
        Some(nodedb_types::Value::Float(f)) => Truth::from_bool(f != 0.0),
        Some(_) => Truth::False,
        None => {
            return Err(crate::Error::PlanError {
                detail: format!("cannot evaluate condition: {condition_sql}"),
            });
        }
    };
    Ok(Edge::ProceduralIf.admits(truth))
}

/// Evaluate a SQL expression as an integer.
///
/// Fast path for literal integers. Falls back to constant evaluation.
pub async fn evaluate_int(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    sql: &str,
) -> crate::Result<i64> {
    if let Ok(v) = sql.trim().parse::<i64>() {
        return Ok(v);
    }

    let ctx = Some((state, database_id, tenant_id));
    match try_eval_constant_with_ctx(sql, ctx, &HashMap::new(), 0)? {
        Some(nodedb_types::Value::Integer(i)) => Ok(i),
        Some(nodedb_types::Value::Decimal(d)) => {
            d.trunc().to_i64().ok_or_else(|| crate::Error::PlanError {
                detail: format!("could not evaluate '{sql}' as integer"),
            })
        }
        Some(nodedb_types::Value::Float(f)) => Ok(f as i64),
        _ => Err(crate::Error::PlanError {
            detail: format!("could not evaluate '{sql}' as integer"),
        }),
    }
}

/// Evaluate a SQL expression and return the result as a `nodedb_types::Value`.
///
/// Fast path for literal values (NULL, TRUE, FALSE, integers, floats, strings).
/// Falls back to constant expression evaluation.
pub async fn evaluate_to_value(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    expr: &str,
) -> crate::Result<nodedb_types::Value> {
    let trimmed = expr.trim();
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Ok(nodedb_types::Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Ok(nodedb_types::Value::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Ok(nodedb_types::Value::Bool(false));
    }
    if let Ok(n) = trimmed.parse::<i64>() {
        return Ok(nodedb_types::Value::Integer(n));
    }
    if let Some(val) = eval_ops::parse_numeric_literal(trimmed) {
        return Ok(val);
    }
    if let Some(literal) = parse_single_quoted_literal(trimmed) {
        return Ok(nodedb_types::Value::String(literal));
    }

    let ctx = Some((state, database_id, tenant_id));
    match try_eval_constant_with_ctx(trimmed, ctx, &HashMap::new(), 0)? {
        Some(val) => Ok(val),
        None => Ok(nodedb_types::Value::Null),
    }
}

/// Parse `trimmed` only when it is one complete SQL single-quoted string
/// literal (with `''` escapes). Compound expressions like `'a' || 'b'` or
/// `'a' = 'b'` contain an unescaped interior quote and return `None` so
/// `try_eval_constant` evaluates them via `sqlparser`.
fn parse_single_quoted_literal(trimmed: &str) -> Option<String> {
    let inner = trimmed.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            if chars.next() != Some('\'') {
                return None;
            }
            out.push('\'');
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

/// Try to evaluate a constant SQL expression without a query dispatch.
///
/// Handles basic arithmetic (+, -, *, /), comparisons, boolean logic,
/// and string concatenation on literal values.
///
/// Returns `Ok(None)` for anything this mini-evaluator doesn't handle
/// (unparseable input, unknown identifiers, unsupported operators,
/// overflow) — callers fold that to `Value::Null`. Returns `Err(ConstEvalError::DivisionByZero)` only when
/// evaluation reaches a `/` or `%` with a zero divisor.
#[cfg(test)]
fn try_eval_constant(sql: &str) -> Result<Option<nodedb_types::Value>, ConstEvalError> {
    try_eval_constant_with_ctx(sql, None, &HashMap::new(), 0)
}

fn try_eval_constant_with_ctx(
    sql: &str,
    ctx: Option<EvalCtx<'_>>,
    params: &HashMap<String, nodedb_types::Value>,
    depth: usize,
) -> Result<Option<nodedb_types::Value>, ConstEvalError> {
    let trimmed = sql.trim();
    // An expression keeps its source spelling, so any whitespace can follow
    // a leading `SELECT`.
    let expr_str = match (trimmed.get(..6), trimmed.get(6..)) {
        (Some(head), Some(rest))
            if head.eq_ignore_ascii_case("SELECT") && rest.starts_with(char::is_whitespace) =>
        {
            rest.trim()
        }
        _ => trimmed,
    };

    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let select_sql = format!("SELECT {expr_str}");
    // reconstructed-sql: parser-only evaluates one constant-expression AST without dispatch
    let Ok(stmts) = sqlparser::parser::Parser::parse_sql(&dialect, &select_sql) else {
        return Ok(None);
    };
    let Some(stmt) = stmts.first() else {
        return Ok(None);
    };

    if let sqlparser::ast::Statement::Query(query) = stmt
        && let sqlparser::ast::SetExpr::Select(select) = &*query.body
        && let Some(sqlparser::ast::SelectItem::UnnamedExpr(expr)) = select.projection.first()
    {
        return eval_expr(expr, ctx, params, depth);
    }
    Ok(None)
}

/// Recursively evaluate a sqlparser expression tree.
fn eval_expr(
    expr: &sqlparser::ast::Expr,
    ctx: Option<EvalCtx<'_>>,
    params: &HashMap<String, nodedb_types::Value>,
    depth: usize,
) -> Result<Option<nodedb_types::Value>, ConstEvalError> {
    use sqlparser::ast::{Expr, UnaryOperator, Value};

    match expr {
        Expr::Identifier(ident) => Ok(params.get(&ident.value.to_ascii_lowercase()).cloned()),
        Expr::Value(v) => Ok(match &v.value {
            Value::Number(n, _) => eval_ops::parse_numeric_literal(n),
            Value::SingleQuotedString(s) => Some(nodedb_types::Value::String(s.clone())),
            Value::Boolean(b) => Some(nodedb_types::Value::Bool(*b)),
            Value::Null => Some(nodedb_types::Value::Null),
            _ => None,
        }),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => Ok(match eval_expr(inner, ctx, params, depth)? {
            Some(nodedb_types::Value::Integer(i)) => i
                .checked_neg()
                .map(nodedb_types::Value::Integer)
                .or_else(|| {
                    Some(nodedb_types::Value::Decimal(-rust_decimal::Decimal::from(
                        i,
                    )))
                }),
            Some(nodedb_types::Value::Decimal(d)) => Some(nodedb_types::Value::Decimal(-d)),
            Some(nodedb_types::Value::Float(f)) => Some(nodedb_types::Value::Float(-f)),
            _ => None,
        }),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => eval_expr(inner, ctx, params, depth),
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: inner,
        } => Ok(eval_expr(inner, ctx, params, depth)?
            .and_then(|v| Truth::from_value(&v))
            .map(|t| t.not().to_value())),
        Expr::IsNull(inner) => {
            Ok(eval_expr(inner, ctx, params, depth)?
                .map(|v| nodedb_types::Value::Bool(v.is_null())))
        }
        Expr::IsNotNull(inner) => {
            Ok(eval_expr(inner, ctx, params, depth)?
                .map(|v| nodedb_types::Value::Bool(!v.is_null())))
        }
        Expr::BinaryOp { left, op, right } => {
            match (
                eval_expr(left, ctx, params, depth)?,
                eval_expr(right, ctx, params, depth)?,
            ) {
                // The planner's folder knows the operators this walk does
                // not, such as an instant plus an interval.
                (Some(l), Some(r)) => match eval_ops::eval_binary_op(&l, op, &r)? {
                    Some(value) => Ok(Some(value)),
                    None => Ok(planner_constant(expr, ctx).ok()),
                },
                _ => Ok(None),
            }
        }
        Expr::Function(func) => eval_function_call(func, ctx, params, depth),
        Expr::Nested(inner) => eval_expr(inner, ctx, params, depth),
        // A typed literal, a cast, CASE, IN, BETWEEN and the rest fold as
        // they do in a VALUES row.
        _ => planner_constant(expr, ctx).map(Some),
    }
}

/// The value of `expr` as the SQL planner folds a constant.
fn planner_constant(
    expr: &sqlparser::ast::Expr,
    ctx: Option<EvalCtx<'_>>,
) -> Result<nodedb_types::Value, ConstEvalError> {
    let builtin = nodedb_crs::CrsContext::builtin_only();
    let crs = ctx.map_or(builtin, |(state, _, _)| {
        crate::control::crs_context::crs_context_for(state)
    });
    let text = expr.to_string();
    crate::control::server::shared::ddl::sql_parse::parse_constant_sql_value_with_session(
        &text,
        &crs,
        &nodedb_sql::SessionEvalContext::default(),
    )
    .map_err(|e| ConstEvalError::Unsupported {
        expr: text,
        cause: e.to_string(),
    })
}

fn eval_function_call(
    func: &sqlparser::ast::Function,
    ctx: Option<EvalCtx<'_>>,
    params: &HashMap<String, nodedb_types::Value>,
    depth: usize,
) -> Result<Option<nodedb_types::Value>, ConstEvalError> {
    use sqlparser::ast::{FunctionArg, FunctionArgExpr, FunctionArguments};

    let name = func
        .name
        .0
        .iter()
        .filter_map(|p| match p {
            sqlparser::ast::ObjectNamePart::Identifier(ident) => {
                Some(ident.value.to_ascii_lowercase())
            }
            _ => None,
        })
        .collect::<Vec<_>>()
        .join(".");

    let mut arg_vals = Vec::new();
    if let FunctionArguments::List(list) = &func.args {
        for arg in &list.args {
            let FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) = arg else {
                return Err(ConstEvalError::FunctionEval(format!(
                    "unsupported argument form in call to {name}()"
                )));
            };
            let Some(val) = eval_expr(e, ctx, params, depth)? else {
                return Ok(None);
            };
            arg_vals.push(val);
        }
    }

    let crs = match ctx {
        Some((state, _, _)) => crate::control::crs_context::crs_context_for(state),
        None => nodedb_crs::CrsContext::builtin_only(),
    };
    match nodedb_query::functions::eval_function(&name, &arg_vals, &crs) {
        Ok(val) => return Ok(Some(val)),
        Err(EvalError::UnknownFunction { .. }) => {}
        Err(e) => return Err(ConstEvalError::FunctionEval(e.to_string())),
    }

    let Some((state, database_id, tenant_id)) = ctx else {
        return Err(ConstEvalError::UndefinedFunction(name));
    };
    let stored = state
        .credentials
        .catalog()
        .get_function_in_database(database_id, tenant_id.as_u64(), &name)
        .map_err(|e| ConstEvalError::FunctionEval(e.to_string()))?;
    let Some(udf) = stored else {
        return Err(ConstEvalError::UndefinedFunction(name));
    };
    if !matches!(
        udf.language,
        crate::control::security::catalog::FunctionLanguage::Sql
    ) {
        return Err(ConstEvalError::FunctionEval(format!(
            "function {name}() is not a SQL function"
        )));
    }
    if arg_vals.len() != udf.parameters.len() {
        return Err(ConstEvalError::FunctionEval(format!(
            "function {name}() expects {} argument(s), got {}",
            udf.parameters.len(),
            arg_vals.len()
        )));
    }
    if depth >= MAX_UDF_EVAL_DEPTH {
        return Err(ConstEvalError::FunctionEval(format!(
            "UDF recursion depth exceeded maximum of {MAX_UDF_EVAL_DEPTH} calling '{name}'"
        )));
    }
    let body = udf.compiled_body_sql.as_deref().unwrap_or(&udf.body_sql);
    let inner_params: HashMap<String, nodedb_types::Value> = udf
        .parameters
        .iter()
        .map(|p| p.name.to_ascii_lowercase())
        .zip(arg_vals)
        .collect();
    try_eval_constant_with_ctx(body, ctx, &inner_params, depth + 1)
}

#[cfg(test)]
#[path = "eval_tests.rs"]
mod tests;
