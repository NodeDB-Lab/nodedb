// SPDX-License-Identifier: BUSL-1.1

//! Three-valued WHERE predicate evaluation for `MATCH` pattern rows.
//!
//! Evaluates compound `AND` / `OR` / `NOT`, `IN` / `NOT IN`, `IS [NOT] NULL`,
//! comparisons (including `NULL` operands), and `NOT EXISTS` sub-patterns under
//! Kleene three-valued logic, collapsing once at [`Edge::Filter`].

use nodedb_query::truth::{Edge, Truth, sql_in, sql_not_in};
use nodedb_types::Value;

use super::super::ast::{ComparisonOp, MatchClause, WherePredicate};
use super::core::execute_clause;
use super::expansion::{VarLenCaps, resolve_collection_filter};
use super::properties::{QueryTail, compare_truth};
use super::row::{Bound, lookup};
use super::types::{BindingRow, ExecutionState};
use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};

/// Data-plane execution context for evaluating nested `NOT EXISTS` clauses.
pub(super) struct NotExistsExec<'a> {
    pub csr: &'a CsrIndex,
    pub varlen_caps: VarLenCaps,
    pub overlay: Option<&'a GraphOverlayDelta>,
}

/// Filter `rows` through `predicate` under Kleene three-valued logic, collapsing
/// at [`Edge::Filter`].
pub(super) fn filter_rows_by_predicate(
    rows: &[BindingRow],
    predicate: &WherePredicate,
    tail: &QueryTail<'_>,
    not_exists: Option<&NotExistsExec<'_>>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let mut kept = Vec::new();
    for row in rows {
        if let Some(truth) = eval_predicate_truth(row, predicate, tail, not_exists)?
            && Edge::Filter.admits(truth)
        {
            kept.push(row.clone());
        }
    }
    Ok(kept)
}

/// Evaluate `predicate` on `row` in Kleene three-valued logic.
///
/// Returns `Ok(None)` when an inner `NOT EXISTS` sub-pattern hit the
/// variable-length expansion cap, signaling the caller to conservatively drop
/// the row.
pub(super) fn eval_predicate_truth(
    row: &BindingRow,
    predicate: &WherePredicate,
    tail: &QueryTail<'_>,
    not_exists: Option<&NotExistsExec<'_>>,
) -> Result<Option<Truth>, crate::Error> {
    match predicate {
        WherePredicate::Equals {
            binding,
            field,
            value,
        } => eval_comparison_truth(row, tail, binding, field, ComparisonOp::Eq, value).map(Some),
        WherePredicate::Comparison {
            binding,
            field,
            op,
            value,
        } => eval_comparison_truth(row, tail, binding, field, *op, value).map(Some),
        WherePredicate::NullComparison { binding, field, .. } => {
            if !field.is_empty() {
                let _ = tail.property(row, binding, field)?;
            }
            Ok(Some(Truth::Unknown))
        }
        WherePredicate::IsNull {
            binding,
            field,
            negated,
        } => eval_is_null_truth(row, tail, binding, field, *negated).map(Some),
        WherePredicate::InList {
            binding,
            field,
            values,
            negated,
        } => eval_in_list_truth(row, tail, binding, field, values, *negated).map(Some),
        WherePredicate::And(parts) => {
            let mut acc = Truth::True;
            for part in parts {
                let Some(t) = eval_predicate_truth(row, part, tail, not_exists)? else {
                    return Ok(None);
                };
                acc = acc.and(t);
                if acc == Truth::False {
                    return Ok(Some(Truth::False));
                }
            }
            Ok(Some(acc))
        }
        WherePredicate::Or(parts) => {
            let mut acc = Truth::False;
            for part in parts {
                let Some(t) = eval_predicate_truth(row, part, tail, not_exists)? else {
                    return Ok(None);
                };
                acc = acc.or(t);
                if acc == Truth::True {
                    return Ok(Some(Truth::True));
                }
            }
            Ok(Some(acc))
        }
        WherePredicate::Not(inner) => {
            Ok(eval_predicate_truth(row, inner, tail, not_exists)?.map(Truth::not))
        }
        WherePredicate::NotExists { sub_pattern } => {
            let exec = not_exists.ok_or_else(|| crate::Error::BadRequest {
                detail:
                    "MATCH: NOT EXISTS cannot be combined with node properties inside OR or NOT"
                        .into(),
            })?;
            eval_not_exists_truth(row, sub_pattern, tail, exec)
        }
        WherePredicate::Id {
            binding,
            op,
            value,
            rhs_is_id,
        } => Ok(Some(eval_id_truth(
            row, tail, binding, *op, value, *rhs_is_id,
        ))),
        WherePredicate::IdNullComparison { .. } => Ok(Some(Truth::Unknown)),
        WherePredicate::IdIsNull { binding, negated } => {
            let is_null = tail.id_value(row, binding).is_none();
            Ok(Some(Truth::from_bool(if *negated {
                !is_null
            } else {
                is_null
            })))
        }
        WherePredicate::IdInList {
            binding,
            values,
            negated,
        } => {
            let lhs_owned = tail.id_value(row, binding);
            let lhs = lhs_owned.as_ref().unwrap_or(&Value::Null);
            Ok(Some(if *negated {
                sql_not_in(lhs, values)
            } else {
                sql_in(lhs, values)
            }))
        }
    }
}

fn eval_not_exists_truth(
    row: &BindingRow,
    sub_pattern: &MatchClause,
    tail: &QueryTail<'_>,
    exec: &NotExistsExec<'_>,
) -> Result<Option<Truth>, crate::Error> {
    let mut sub_state = ExecutionState::new(None, exec.varlen_caps);
    sub_state.collection_filter = resolve_collection_filter(tail.docs.collection(), exec.csr);
    let sub_rows = execute_clause(
        sub_pattern,
        exec.csr,
        std::slice::from_ref(row),
        &mut sub_state,
        None,
        exec.overlay,
    )?;
    if sub_state.truncated() {
        return Ok(None);
    }
    Ok(Some(Truth::from_bool(sub_rows.is_empty())))
}

fn eval_is_null_truth(
    row: &BindingRow,
    tail: &QueryTail<'_>,
    binding: &str,
    field: &str,
    negated: bool,
) -> Result<Truth, crate::Error> {
    let is_null = if field.is_empty() {
        matches!(lookup(row, binding), Bound::Unbound | Bound::Null)
    } else {
        tail.property(row, binding, field)?
            .is_none_or(|v| v.is_null())
    };
    Ok(Truth::from_bool(if negated { !is_null } else { is_null }))
}

fn eval_in_list_truth(
    row: &BindingRow,
    tail: &QueryTail<'_>,
    binding: &str,
    field: &str,
    values: &[Value],
    negated: bool,
) -> Result<Truth, crate::Error> {
    let lhs_owned: Value;
    let lhs = if field.is_empty() {
        match lookup(row, binding) {
            Bound::Text(text) => {
                lhs_owned = Value::String(text.to_string());
                &lhs_owned
            }
            Bound::Null | Bound::Unbound => &Value::Null,
        }
    } else {
        match tail.property(row, binding, field)? {
            Some(v) => {
                lhs_owned = v;
                &lhs_owned
            }
            None => &Value::Null,
        }
    };
    Ok(if negated {
        sql_not_in(lhs, values)
    } else {
        sql_in(lhs, values)
    })
}

fn eval_comparison_truth(
    row: &BindingRow,
    tail: &QueryTail<'_>,
    binding: &str,
    field: &str,
    op: ComparisonOp,
    value: &str,
) -> Result<Truth, crate::Error> {
    if field.is_empty() {
        let lhs = match lookup(row, binding) {
            Bound::Text(text) => text,
            Bound::Null => return Ok(Truth::Unknown),
            // An Eq on an unbound identity is false; an ordering or Neq is
            // unevaluable and keeps the row.
            Bound::Unbound => return Ok(Truth::from_bool(op != ComparisonOp::Eq)),
        };
        let rhs = match (op, lookup(row, value)) {
            (ComparisonOp::Eq, _) | (_, Bound::Unbound) => value,
            (_, Bound::Text(text)) => text,
            (_, Bound::Null) => return Ok(Truth::Unknown),
        };
        return Ok(identity_op_truth(&op, lhs, rhs));
    }
    let expected = coerce_literal(value);
    Ok(match tail.property(row, binding, field)? {
        Some(stored) => compare_truth(op, &stored, &expected),
        None => Truth::Unknown,
    })
}

/// Evaluate `id(<binding>) <op> <rhs>` without numeric/bool coercion under 3VL.
/// Unbound or `Null` bindings yield `Truth::Unknown`.
fn eval_id_truth(
    row: &BindingRow,
    tail: &QueryTail<'_>,
    binding: &str,
    op: ComparisonOp,
    value: &str,
    rhs_is_id: bool,
) -> Truth {
    let Some(lhs) = tail.id_value(row, binding) else {
        return Truth::Unknown;
    };
    let rhs = if rhs_is_id {
        match tail.id_value(row, value) {
            Some(v) => v,
            None => return Truth::Unknown,
        }
    } else {
        Value::String(value.to_string())
    };
    compare_truth(op, &lhs, &rhs)
}

/// Apply a `ComparisonOp` to two string-typed node identities.
///
/// For node-identity comparisons (empty `field`), identities are strings so
/// only `Eq` and `Neq` have defined semantics. Ordering operators (`Lt`, `Lte`,
/// `Gt`, `Gte`) are not meaningful for opaque node names; we conservatively
/// keep every row rather than silently drop on an unevaluable predicate.
pub(super) fn identity_op_truth(op: &ComparisonOp, lhs: &str, rhs: &str) -> Truth {
    match op {
        ComparisonOp::Eq => Truth::from_bool(lhs == rhs),
        ComparisonOp::Neq => Truth::from_bool(lhs != rhs),
        // Ordering on node identities is undefined — preserve the row.
        ComparisonOp::Lt | ComparisonOp::Lte | ComparisonOp::Gt | ComparisonOp::Gte => Truth::True,
    }
}

/// Coerce a raw WHERE-literal string into a typed [`nodedb_types::Value`].
///
/// The parser stores the RHS of a property predicate as a bare string, quotes
/// stripped, so the literal's kind is recovered here. The order is integer,
/// float, bool, else text. `WHERE a.age = '25'` against an integer field `25`
/// is equal, and `WHERE a.active = true` against a bool field matches.
pub(super) fn coerce_literal(expected: &str) -> Value {
    if let Ok(i) = expected.parse::<i64>() {
        Value::Integer(i)
    } else if let Ok(f) = expected.parse::<f64>() {
        Value::Float(f)
    } else if let Ok(b) = expected.parse::<bool>() {
        Value::Bool(b)
    } else {
        Value::String(expected.to_string())
    }
}
