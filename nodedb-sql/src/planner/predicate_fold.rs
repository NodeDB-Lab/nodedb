// SPDX-License-Identifier: Apache-2.0

//! Plan-time folding of predicates over constants: comparisons, AND, OR,
//! NOT, IS NULL, IS NOT NULL and IS [NOT] DISTINCT FROM.
//!
//! Each operator folds through the row-scope evaluator in `nodedb_query`.
//! A folded predicate and a run-time predicate then give one answer. SQL
//! three-valued logic holds: a comparison with NULL is NULL. `IS [NOT]
//! DISTINCT FROM` is the exception: it is never NULL.

use nodedb_query::expr::binary::eval_binary_op;
use nodedb_query::expr::types::BinaryOp as EvalBinaryOp;
use nodedb_types::Value;

use super::const_fold::{FoldResult, eval_failure};
use super::fold_value::{ndb_to_sql_value, sql_to_ndb_value};
use crate::error::SqlError;
use crate::types::{BinaryOp, SqlExpr, SqlValue, UnaryOp};

/// Whether `op` is a comparison, AND or OR.
pub(crate) fn is_predicate_op(op: BinaryOp) -> bool {
    match op {
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => true,
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::Concat => false,
    }
}

/// Whether `expr` is a predicate, whose value is a boolean or NULL.
pub(crate) fn is_predicate_expr(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::BinaryOp { op, .. } => is_predicate_op(*op),
        SqlExpr::UnaryOp {
            op: UnaryOp::Not, ..
        }
        | SqlExpr::IsNull { .. }
        | SqlExpr::InList { .. }
        | SqlExpr::QuantifiedCompare { .. }
        | SqlExpr::Between { .. }
        | SqlExpr::Like { .. } => true,
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg, ..
        }
        | SqlExpr::Column { .. }
        | SqlExpr::Literal(_)
        | SqlExpr::Function { .. }
        | SqlExpr::Cast { .. }
        | SqlExpr::Case { .. }
        | SqlExpr::ArrayLiteral(_)
        | SqlExpr::Subquery(_)
        | SqlExpr::Wildcard => false,
    }
}

/// `left op right` over folded operands, as the row-scope evaluator computes
/// it.
pub(crate) fn fold_by_evaluator(left: SqlValue, op: BinaryOp, right: SqlValue) -> FoldResult {
    let op = crate::query_expr::convert_binary_op(op)?;
    evaluate(sql_to_ndb_value(left), op, sql_to_ndb_value(right))
}

/// [`fold_by_evaluator`] for an operand pair with no arithmetic of its own.
///
/// The evaluator gives NULL for arithmetic over a value that is no number.
/// Two non-NULL constants with that result hold no answer: text that spells
/// no number is refused, and any other pair does not fold.
pub(crate) fn fold_mixed_pair(left: SqlValue, op: BinaryOp, right: SqlValue) -> FoldResult {
    let arithmetic = matches!(
        op,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod
    );
    if !arithmetic || matches!(left, SqlValue::Null) || matches!(right, SqlValue::Null) {
        return fold_by_evaluator(left, op, right);
    }
    let unread = match (&left, &right) {
        (SqlValue::String(text), number) | (number, SqlValue::String(text)) => {
            numeric_type_name(number).map(|type_name| SqlError::InvalidTextRepresentation {
                type_name,
                text: text.clone(),
            })
        }
        _ => None,
    };
    match (fold_by_evaluator(left, op, right)?, unread) {
        (Some(SqlValue::Null), Some(refusal)) => Err(refusal),
        (Some(SqlValue::Null), None) => Ok(None),
        (folded, _) => Ok(folded),
    }
}

/// The type a text operand is read as beside `number`.
fn numeric_type_name(number: &SqlValue) -> Option<&'static str> {
    match number {
        SqlValue::Int(_) => Some("integer"),
        SqlValue::Float(_) => Some("double precision"),
        SqlValue::Decimal(_) => Some("numeric"),
        _ => None,
    }
}

/// `NOT value`. The row-scope evaluator runs NOT as `value = false`, so the
/// fold does too.
pub(crate) fn fold_not(value: SqlValue) -> FoldResult {
    evaluate(
        sql_to_ndb_value(value),
        EvalBinaryOp::Eq,
        Value::Bool(false),
    )
}

/// `value IS NULL`, or `value IS NOT NULL` when `negated`.
pub(crate) fn fold_is_null(value: &SqlValue, negated: bool) -> FoldResult {
    Ok(Some(SqlValue::Bool(
        matches!(value, SqlValue::Null) != negated,
    )))
}

/// `left op right` through the row-scope evaluator.
fn evaluate(left: Value, op: EvalBinaryOp, right: Value) -> FoldResult {
    match eval_binary_op(&left, op, &right) {
        Ok(value) => Ok(Some(ndb_to_sql_value(value))),
        Err(e) => eval_failure(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(i: i64) -> SqlValue {
        SqlValue::Int(i)
    }

    fn text(s: &str) -> SqlValue {
        SqlValue::String(s.into())
    }

    #[test]
    fn arithmetic_over_text_that_spells_no_number_is_refused() {
        for (left, op, right) in [
            (text("abc"), BinaryOp::Add, int(1)),
            (int(5), BinaryOp::Sub, text("x")),
            (text(""), BinaryOp::Mul, int(2)),
        ] {
            assert!(matches!(
                fold_mixed_pair(left, op, right),
                Err(SqlError::InvalidTextRepresentation {
                    type_name: "integer",
                    ..
                })
            ));
        }
        assert_ne!(
            fold_mixed_pair(text("5"), BinaryOp::Add, int(1)).unwrap(),
            Some(SqlValue::Null)
        );
        assert_eq!(
            fold_mixed_pair(SqlValue::Null, BinaryOp::Add, int(1)).unwrap(),
            Some(SqlValue::Null)
        );
        assert_eq!(
            fold_mixed_pair(SqlValue::Bool(true), BinaryOp::Add, text("x")).unwrap(),
            None
        );
    }

    fn folded(result: FoldResult) -> SqlValue {
        result
            .unwrap_or_else(|e| panic!("fold failed: {e}"))
            .unwrap_or_else(|| panic!("fold gave no value"))
    }

    #[test]
    fn comparisons_fold_to_a_boolean() {
        let t = SqlValue::Bool(true);
        let f = SqlValue::Bool(false);
        assert_eq!(folded(fold_by_evaluator(int(1), BinaryOp::Eq, int(1))), t);
        assert_eq!(folded(fold_by_evaluator(int(2), BinaryOp::Gt, int(1))), t);
        assert_eq!(folded(fold_by_evaluator(int(2), BinaryOp::Le, int(1))), f);
        assert_eq!(folded(fold_by_evaluator(int(1), BinaryOp::Ne, int(1))), f);
        assert_eq!(
            folded(fold_by_evaluator(text("a"), BinaryOp::Eq, text("a"))),
            t
        );
        assert_eq!(
            folded(fold_by_evaluator(text("a"), BinaryOp::Lt, text("b"))),
            t
        );
    }

    #[test]
    fn a_comparison_with_null_is_null() {
        for op in [BinaryOp::Eq, BinaryOp::Ne, BinaryOp::Lt] {
            assert_eq!(
                folded(fold_by_evaluator(SqlValue::Null, op, int(1))),
                SqlValue::Null
            );
            assert_eq!(
                folded(fold_by_evaluator(int(1), op, SqlValue::Null)),
                SqlValue::Null
            );
        }
    }

    #[test]
    fn and_or_follow_three_valued_logic() {
        let t = SqlValue::Bool(true);
        let f = SqlValue::Bool(false);
        let n = SqlValue::Null;
        for (l, op, r, want) in [
            (t.clone(), BinaryOp::And, n.clone(), n.clone()),
            (f.clone(), BinaryOp::And, n.clone(), f.clone()),
            (t.clone(), BinaryOp::And, t.clone(), t.clone()),
            (t.clone(), BinaryOp::Or, n.clone(), t.clone()),
            (f.clone(), BinaryOp::Or, n.clone(), n.clone()),
            (f.clone(), BinaryOp::Or, f.clone(), f.clone()),
        ] {
            assert_eq!(
                folded(fold_by_evaluator(l.clone(), op, r.clone())),
                want,
                "{l:?} {op:?} {r:?}"
            );
        }
    }

    #[test]
    fn not_and_is_null_fold() {
        assert_eq!(
            folded(fold_not(SqlValue::Bool(true))),
            SqlValue::Bool(false)
        );
        assert_eq!(
            folded(fold_not(SqlValue::Bool(false))),
            SqlValue::Bool(true)
        );
        assert_eq!(folded(fold_not(SqlValue::Null)), SqlValue::Null);
        assert_eq!(
            folded(fold_is_null(&SqlValue::Null, false)),
            SqlValue::Bool(true)
        );
        assert_eq!(folded(fold_is_null(&int(1), false)), SqlValue::Bool(false));
        assert_eq!(folded(fold_is_null(&int(1), true)), SqlValue::Bool(true));
    }

    #[test]
    fn arithmetic_is_no_predicate() {
        assert!(!is_predicate_op(BinaryOp::Add));
        assert!(!is_predicate_op(BinaryOp::Concat));
        assert!(is_predicate_op(BinaryOp::Ge));
        assert!(is_predicate_op(BinaryOp::IsDistinctFrom));
        assert!(is_predicate_op(BinaryOp::IsNotDistinctFrom));
    }

    /// `IS [NOT] DISTINCT FROM` folds to a boolean, NULL operands included.
    #[test]
    fn is_distinct_from_folds_null_safely() {
        let n = SqlValue::Null;
        for (l, r, distinct) in [
            (int(1), int(1), false),
            (int(1), int(2), true),
            (int(1), n.clone(), true),
            (n.clone(), int(1), true),
            (n.clone(), n.clone(), false),
            (text("a"), text("a"), false),
        ] {
            assert_eq!(
                folded(fold_by_evaluator(
                    l.clone(),
                    BinaryOp::IsDistinctFrom,
                    r.clone()
                )),
                SqlValue::Bool(distinct),
                "{l:?} IS DISTINCT FROM {r:?}"
            );
            assert_eq!(
                folded(fold_by_evaluator(
                    l.clone(),
                    BinaryOp::IsNotDistinctFrom,
                    r.clone()
                )),
                SqlValue::Bool(!distinct),
                "{l:?} IS NOT DISTINCT FROM {r:?}"
            );
        }
    }
}
