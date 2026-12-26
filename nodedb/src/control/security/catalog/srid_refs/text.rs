// SPDX-License-Identifier: BUSL-1.1

//! Whether definition text names an SRID in an SRID role.
//!
//! The text parses with the expression parser the write path evaluates
//! definitions with. Text that parser does not take, such as a CHECK with
//! a subquery or an event action, parses as SQL statements instead. Both
//! apply the same rules from `nodedb_query::geo_functions::srid_refs`.
//!
//! Some stored text parses neither way and still runs: the server rewrites
//! NodeDB statements such as `PUBLISH TO` or `INSERT INTO c { ... }` before
//! the SQL parser sees them. A DDL statement parses, and declares types no
//! expression holds. An SRID argument can also be computed, by a `CASE` for
//! one. For all three, the scan looks for the code in the text itself:
//! text without it names nothing, and text with it counts as a reference.

use std::ops::ControlFlow;

use nodedb_query::geo_functions::{
    expr_names_srid, literal_geometry_srid, literal_srid_code, srid_arg_position, type_names_srid,
};
use nodedb_types::Value;
use sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, ObjectNamePart, Statement,
    Value as SqlValue, visit_expressions,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use super::usage::SridUse;

/// What `text` says about `code`.
pub fn text_srid_use(text: &str, code: u32) -> SridUse {
    if text.trim().is_empty() {
        return SridUse::Absent;
    }
    let tree = nodedb_query::expr_parse::parse_generated_expr(text).ok();
    if let Some((expr, _)) = &tree
        && expr_names_srid(expr, code)
    {
        return SridUse::Named;
    }
    let parsed = statements(text);
    if let Some(parsed) = &parsed
        && any_expression(parsed, |expr| sql_expr_names_srid(expr, code))
    {
        return SridUse::Named;
    }
    let read_in_full = tree.is_some()
        || parsed
            .as_ref()
            .is_some_and(|parsed| parsed.iter().all(expressions_hold_every_role));
    let computed = parsed.as_deref().is_some_and(any_srid_is_computed);
    if (!read_in_full || computed) && holds_code(text, code) {
        return SridUse::Unreadable;
    }
    SridUse::Absent
}

/// Whether `text` calls a geo function with an SRID argument that is no
/// literal, such as a variable or a `CASE`. The code it holds at run time
/// comes from another expression. Text that does not parse shows no
/// arguments, so a word that names such a function counts.
pub fn text_computes_srid(text: &str) -> bool {
    match statements(text) {
        Some(parsed) => any_srid_is_computed(&parsed),
        None => text
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|word| srid_arg_position(word).is_some()),
    }
}

fn any_srid_is_computed(parsed: &[Statement]) -> bool {
    any_expression(parsed, |expr| {
        srid_argument(expr).is_some_and(|arg| srid_literal(arg).is_none())
    })
}

/// Whether `test` holds for one expression node of `parsed`.
fn any_expression(parsed: &[Statement], test: impl Fn(&Expr) -> bool) -> bool {
    parsed.iter().any(|statement| {
        visit_expressions(statement, |expr| {
            if test(expr) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .is_break()
    })
}

/// Whether every SRID role of `statement` sits in an expression: a query or
/// a DML statement. Any other statement can declare types too.
fn expressions_hold_every_role(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Query(_)
            | Statement::Insert(_)
            | Statement::Update(_)
            | Statement::Delete(_)
            | Statement::Merge(_)
            | Statement::Call(_)
    )
}

/// Whether `text` holds `code` in a form an SRID role reads: as a whole
/// decimal number, leading zeros included, or as the four hex SRID bytes of
/// an EWKB literal in either byte order.
pub fn holds_code(text: &str, code: u32) -> bool {
    let digits = code.to_string();
    let is_digit = |c: char| c.is_ascii_digit();
    let as_number = text.match_indices(&digits).any(|(at, _)| {
        let before = text[..at].trim_end_matches('0');
        let after = &text[at + digits.len()..];
        !before.ends_with(is_digit) && !after.starts_with(is_digit)
    });
    let lower = text.to_ascii_lowercase();
    as_number
        || lower.contains(&format!("{code:08x}"))
        || lower.contains(&format!("{:08x}", code.swap_bytes()))
}

/// `text` as statements, else as the expression of a `SELECT`.
fn statements(text: &str) -> Option<Vec<Statement>> {
    let dialect = GenericDialect {};
    // reconstructed-sql: parser-only scans stored SQL text for SRID literals without dispatch
    if let Ok(statements) = Parser::parse_sql(&dialect, text) {
        return Some(statements);
    }
    let select = format!("SELECT ({text})");
    // reconstructed-sql: parser-only scans a stored SQL expression for SRID literals without dispatch
    Parser::parse_sql(&dialect, &select).ok()
}

/// Whether one SQL expression node names `code`: a geometry literal, a
/// literal in a geo function's SRID argument, or a cast to a geometry type
/// that declares it. The visitor reaches every nested node.
fn sql_expr_names_srid(expr: &Expr, code: u32) -> bool {
    match expr {
        Expr::Value(v) => {
            literal_value(&v.value).is_some_and(|value| literal_geometry_srid(&value) == Some(code))
        }
        Expr::Cast { data_type, .. } => type_names_srid(&data_type.to_string(), code),
        _ => srid_argument(expr).and_then(srid_literal) == Some(i64::from(code)),
    }
}

/// The SRID argument of a geo function call.
fn srid_argument(expr: &Expr) -> Option<&Expr> {
    let Expr::Function(function) = expr else {
        return None;
    };
    let ObjectNamePart::Identifier(name) = function.name.0.last()? else {
        return None;
    };
    let FunctionArguments::List(list) = &function.args else {
        return None;
    };
    match list.args.get(srid_arg_position(&name.value)?)? {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) => Some(arg),
        _ => None,
    }
}

/// The code an SRID argument holds when it is a literal, through casts.
fn srid_literal(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Value(v) => literal_value(&v.value).and_then(|value| literal_srid_code(&value)),
        Expr::Cast { expr, .. } | Expr::Nested(expr) => srid_literal(expr),
        _ => None,
    }
}

/// A number or string literal as a `Value`.
fn literal_value(value: &SqlValue) -> Option<Value> {
    match value {
        SqlValue::Number(n, _) => n
            .parse::<i64>()
            .map(Value::Integer)
            .ok()
            .or_else(|| n.parse::<f64>().ok().map(Value::Float)),
        SqlValue::SingleQuotedString(s) | SqlValue::EscapedStringLiteral(s) => {
            Some(Value::String(s.clone()))
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
