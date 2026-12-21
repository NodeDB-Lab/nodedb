// SPDX-License-Identifier: BUSL-1.1

//! Type the literals of a compiled RLS predicate against the collection's
//! declared columns.
//!
//! A policy literal reaches the parser as whatever the author typed:
//! `captured_at > 1583402400000` or `captured_at > '2020-03-05'`. The Data
//! Plane compares an instant column against a typed instant, and an untyped
//! integer has no order against one, so a policy left untyped matches
//! nothing on such a column. This pass reads every literal compared against
//! a declared column through
//! [`nodedb_sql::planner::compare_type::coerce_column_literal`], the rule
//! the planner applies to a query's `WHERE` literal, so a policy and a
//! query on the same column agree.
//!
//! A literal the declared type cannot read (`captured_at >= true`) is an
//! error naming the column and the literal. The caller refuses the policy:
//! a policy that cannot be enforced as written is never stored.

use nodedb_sql::planner::compare_type::coerce_column_literal;
use nodedb_sql::types::{ColumnInfo, SqlValue};
use nodedb_types::json_msgpack::InstantKind;

use super::predicate::{CompareOp, PredicateValue, RlsPredicate};

/// Type every literal in `predicate` that a `Compare` node pairs with a
/// declared column of `columns`.
///
/// Literals on `CONTAINS` / `INTERSECTS` nodes and on plan-time-only
/// comparisons (`$auth.x = 'lit'`, which name no document field) are left
/// as written: neither compares a literal against a declared scalar column.
pub fn type_predicate_literals(
    predicate: RlsPredicate,
    columns: &[ColumnInfo],
) -> crate::Result<RlsPredicate> {
    Ok(match predicate {
        RlsPredicate::Compare { field, op, value } => {
            let value = type_compare_literal(&field, op, value, columns)?;
            RlsPredicate::Compare { field, op, value }
        }
        RlsPredicate::And(children) => RlsPredicate::And(type_children(children, columns)?),
        RlsPredicate::Or(children) => RlsPredicate::Or(type_children(children, columns)?),
        RlsPredicate::Not(inner) => {
            RlsPredicate::Not(Box::new(type_predicate_literals(*inner, columns)?))
        }
        RlsPredicate::Contains { .. }
        | RlsPredicate::Intersects { .. }
        | RlsPredicate::CompareValues { .. }
        | RlsPredicate::AlwaysTrue
        | RlsPredicate::AlwaysFalse => predicate,
    })
}

fn type_children(
    children: Vec<RlsPredicate>,
    columns: &[ColumnInfo],
) -> crate::Result<Vec<RlsPredicate>> {
    children
        .into_iter()
        .map(|child| type_predicate_literals(child, columns))
        .collect()
}

/// The SQL operator a policy comparison runs as. `None` for a pattern or
/// NULL test, which compares no literal against the column's type.
fn compare_symbol(op: CompareOp) -> Option<&'static str> {
    match op {
        CompareOp::Eq | CompareOp::In | CompareOp::NotIn => Some("="),
        CompareOp::Ne => Some("<>"),
        CompareOp::Gt => Some(">"),
        CompareOp::Gte => Some(">="),
        CompareOp::Lt => Some("<"),
        CompareOp::Lte => Some("<="),
        CompareOp::Like | CompareOp::ILike | CompareOp::IsNull | CompareOp::IsNotNull => None,
    }
}

/// Type the right-hand side of `field <op> value` when it is a literal and
/// `field` names a declared column.
fn type_compare_literal(
    field: &str,
    op: CompareOp,
    value: PredicateValue,
    columns: &[ColumnInfo],
) -> crate::Result<PredicateValue> {
    let PredicateValue::Literal(literal) = value else {
        return Ok(value);
    };
    let Some(symbol) = compare_symbol(op) else {
        return Ok(PredicateValue::Literal(literal));
    };
    let Some(column) = columns
        .iter()
        .find(|column| column.name.eq_ignore_ascii_case(field))
    else {
        return Ok(PredicateValue::Literal(literal));
    };
    let Some(sql_literal) = json_to_sql_literal(&literal) else {
        return Ok(PredicateValue::Literal(literal));
    };
    let coerced = coerce_column_literal(column, symbol, sql_literal).map_err(|error| {
        crate::Error::BadRequest {
            detail: format!("RLS predicate on column '{}': {error}", column.name),
        }
    })?;
    Ok(sql_literal_to_predicate_value(coerced, literal))
}

/// The `SqlValue` a policy literal denotes, for the literal kinds the policy
/// parser produces. An array or object literal has no scalar form and stays
/// as written.
fn json_to_sql_literal(literal: &serde_json::Value) -> Option<SqlValue> {
    match literal {
        serde_json::Value::Null => Some(SqlValue::Null),
        serde_json::Value::Bool(b) => Some(SqlValue::Bool(*b)),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(SqlValue::Int)
            .or_else(|| n.as_f64().map(SqlValue::Float)),
        serde_json::Value::String(s) => Some(SqlValue::String(s.clone())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => None,
    }
}

/// The predicate value a coerced literal becomes: a typed instant, or the
/// original literal when the declared type imposed no representation.
fn sql_literal_to_predicate_value(
    coerced: SqlValue,
    original: serde_json::Value,
) -> PredicateValue {
    match coerced {
        SqlValue::Timestamp(at) => PredicateValue::Instant {
            at,
            kind: InstantKind::Naive,
        },
        SqlValue::Timestamptz(at) => PredicateValue::Instant {
            at,
            kind: InstantKind::Utc,
        },
        SqlValue::Null
        | SqlValue::Bool(_)
        | SqlValue::Int(_)
        | SqlValue::Float(_)
        | SqlValue::Decimal(_)
        | SqlValue::String(_)
        | SqlValue::Bytes(_)
        | SqlValue::Uuid(_)
        | SqlValue::Array(_)
        | SqlValue::Object(_)
        | SqlValue::Geometry(_)
        | SqlValue::Duration(_) => PredicateValue::Literal(original),
    }
}

#[cfg(test)]
#[path = "predicate_typing_tests.rs"]
mod tests;
