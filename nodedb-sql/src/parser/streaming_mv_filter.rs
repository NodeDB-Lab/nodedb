// SPDX-License-Identifier: Apache-2.0

//! Compiler for the `WHERE` predicate of a streaming materialized view.
//!
//! `CREATE` and the registry load both compile the stored text here, so the
//! predicate `CREATE` accepts is the predicate each change event is tested
//! against.

use std::sync::LazyLock;

use nodedb_crs::CrsContext;
use nodedb_query::{EvalError, SqlExpr};
use nodedb_types::Value;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::query_expr::convert_sql_expr_qualified;
use crate::resolver::{ColumnScope, expr::convert_expr};

static FUNCTIONS: LazyLock<FunctionRegistry> = LazyLock::new(FunctionRegistry::new);

/// Compile a streaming MV `WHERE` predicate into the row-evaluator form.
///
/// Fails on a predicate the view cannot evaluate against one change event:
/// - a subquery or a wildcard;
/// - a qualified column;
/// - `new_value` or `old_value`, which the event row does not hold;
/// - an aggregate or window function;
/// - a function with no row evaluator.
pub fn compile_streaming_mv_filter(filter_sql: &str) -> Result<SqlExpr> {
    let normalized = super::pg16_literals::normalize_sql_for_parser(filter_sql)?;
    let dialect = PostgreSqlDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(&normalized)?;
    let parsed = parser.parse_expr()?;
    if parser.peek_token().token != Token::EOF {
        return Err(unsupported(format!(
            "streaming MV WHERE '{filter_sql}' has trailing text"
        )));
    }
    let converted = convert_expr(&parsed, &ColumnScope::Unchecked)?;
    let compiled = convert_sql_expr_qualified::<SqlError>(&converted, &event_column)?;
    refuse_unevaluable_calls(&compiled)?;
    Ok(compiled)
}

fn unsupported(detail: String) -> SqlError {
    SqlError::Unsupported { detail }
}

/// The name a column reference reads from the event row.
fn event_column(name: &str) -> Result<String> {
    if name.contains('.') {
        return Err(unsupported(format!(
            "streaming MV WHERE cannot read the qualified column '{name}'; write the column \
             name alone"
        )));
    }
    if matches!(name, "new_value" | "old_value") {
        return Err(unsupported(format!(
            "streaming MV WHERE cannot read '{name}'; name the field itself"
        )));
    }
    Ok(name.to_string())
}

fn refuse_unevaluable_calls(expr: &SqlExpr) -> Result<()> {
    match expr {
        SqlExpr::Column(_) | SqlExpr::Literal(_) => Ok(()),
        SqlExpr::OldColumn(name) | SqlExpr::ExcludedColumn(name) => Err(unsupported(format!(
            "streaming MV WHERE cannot read '{name}': an event has no row of that kind"
        ))),
        SqlExpr::Function { name, args } => {
            refuse_unevaluable_function(name, args.len())?;
            args.iter().try_for_each(refuse_unevaluable_calls)
        }
        SqlExpr::Coalesce(args) => args.iter().try_for_each(refuse_unevaluable_calls),
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            refuse_unevaluable_calls(left)?;
            refuse_unevaluable_calls(right)
        }
        SqlExpr::NullIf(left, right) => {
            refuse_unevaluable_calls(left)?;
            refuse_unevaluable_calls(right)
        }
        SqlExpr::Negate(inner)
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => refuse_unevaluable_calls(inner),
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            if let Some(operand) = operand {
                refuse_unevaluable_calls(operand)?;
            }
            for (when, then) in when_thens {
                refuse_unevaluable_calls(when)?;
                refuse_unevaluable_calls(then)?;
            }
            if let Some(else_expr) = else_expr {
                refuse_unevaluable_calls(else_expr)?;
            }
            Ok(())
        }
    }
}

fn refuse_unevaluable_function(name: &str, arity: usize) -> Result<()> {
    // The evaluator dispatches on the name, so NULL arguments answer whether
    // it has one.
    let no_evaluator = matches!(
        nodedb_query::functions::eval_function(
            name,
            &vec![Value::Null; arity],
            &CrsContext::builtin_only(),
        ),
        Err(EvalError::UnknownFunction { .. })
    );
    if no_evaluator || FUNCTIONS.is_aggregate(name) || FUNCTIONS.is_window(name) {
        return Err(unsupported(format!(
            "streaming MV WHERE cannot evaluate {name}() on one event"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    /// A quantified comparison reads one event's columns, so it compiles and
    /// tests each event.
    #[test]
    fn a_quantified_comparison_tests_one_event() {
        let filter = compile_streaming_mv_filter("status = ANY(ARRAY['new', 'paid'])")
            .expect("the predicate compiles");
        for (status, admitted) in [("paid", true), ("void", false)] {
            let event = Value::Object(HashMap::from([(
                "status".to_string(),
                Value::String(status.to_string()),
            )]));
            assert_eq!(
                filter
                    .eval(&event, &CrsContext::builtin_only())
                    .expect("the predicate evaluates"),
                Value::Bool(admitted),
                "{status}"
            );
        }
    }
}
