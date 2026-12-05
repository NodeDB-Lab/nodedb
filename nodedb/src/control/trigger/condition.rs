// SPDX-License-Identifier: BUSL-1.1

//! Trigger `WHEN` condition parsing and three-valued evaluation via
//! [`nodedb_query::Edge::TriggerWhen`].

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::{Edge, EvalError, SqlExpr, Truth};
use nodedb_types::Value;

use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::sql_plan_convert::expr::sql_expr_to_trigger_expr;

/// Evaluate a constant boolean condition without expression parsing.
///
/// Returns `Some(Edge::TriggerWhen.admits(...))` for constants (`TRUE`,
/// `FALSE`, `1`, `0`, `NULL`), or `None` when full expression evaluation is
/// needed.
pub fn try_eval_simple_condition(condition: &str) -> Option<bool> {
    let trimmed = condition.trim();
    if trimmed.eq_ignore_ascii_case("TRUE") || trimmed == "1" {
        Some(Edge::TriggerWhen.admits(Truth::True))
    } else if trimmed.eq_ignore_ascii_case("FALSE") || trimmed == "0" {
        Some(Edge::TriggerWhen.admits(Truth::False))
    } else if trimmed.eq_ignore_ascii_case("NULL") {
        Some(Edge::TriggerWhen.admits(Truth::Unknown))
    } else {
        None
    }
}

/// Parse and validate a trigger `WHEN` condition into a row-evaluable
/// [`SqlExpr`].
pub fn parse_when_condition(condition: &str) -> Result<SqlExpr, nodedb_sql::SqlError> {
    let parsed = nodedb_sql::parse_expr_string(condition)?;
    Ok(sql_expr_to_trigger_expr(&parsed))
}

/// Evaluate a trigger `WHEN` clause against row bindings in Kleene
/// three-valued logic, collapsed via [`Edge::TriggerWhen`].
///
/// Missing `NEW.*` or `OLD.*` fields read as SQL `NULL` (`Truth::Unknown`), so
/// comparisons against missing/NULL values collapse to `false` (do not fire).
/// Division/modulo by zero propagates as `Err(EvalError::DivisionByZero)`.
pub fn evaluate_when_condition(
    condition: &str,
    bindings: &RowBindings,
    crs: &CrsContext<'_>,
) -> Result<bool, EvalError> {
    if let Some(result) = try_eval_simple_condition(condition) {
        return Ok(result);
    }
    let Ok(expr) = parse_when_condition(condition) else {
        return Ok(false);
    };
    let new_doc = row_to_value(bindings.new_row(), Some(bindings));
    let old_doc = row_to_value(bindings.old_row(), None);
    let val = expr.eval_with_old(&new_doc, &old_doc, crs)?;
    Ok(Edge::TriggerWhen.admits(Truth::from_truthy(&val)))
}

fn row_to_value(row: Option<&HashMap<String, Value>>, tg_vars: Option<&RowBindings>) -> Value {
    let mut map: HashMap<String, Value> = match row {
        Some(fields) => {
            let mut out = HashMap::with_capacity(fields.len() + 3);
            for (k, v) in fields {
                let lower = k.to_lowercase();
                if lower != *k {
                    out.entry(lower).or_insert_with(|| v.clone());
                }
                out.insert(k.clone(), v.clone());
            }
            out
        }
        None => HashMap::new(),
    };
    if let Some(b) = tg_vars {
        map.entry("tg_op".to_string())
            .or_insert_with(|| Value::String(b.tg_op().to_string()));
        map.entry("tg_table_name".to_string())
            .or_insert_with(|| Value::String(b.tg_table_name().to_string()));
        map.entry("tg_when".to_string())
            .or_insert_with(|| Value::String(b.tg_when().to_string()));
    }
    Value::Object(map)
}
