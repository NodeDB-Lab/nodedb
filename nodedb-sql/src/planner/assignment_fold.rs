// SPDX-License-Identifier: Apache-2.0

//! The plan-time value of a write expression outside a `VALUES` clause.
//!
//! A `SET col = <expr>` assignment and a MERGE `INSERT VALUES` slot arrive
//! as resolved [`SqlExpr`]s. When the expression is a constant, the planner
//! folds it here through the shared constant folder, the one a `VALUES`
//! cell folds through. The declared-type coercion then sees a value, the
//! same as for an `INSERT` row. `ARRAY[0.0, 1.0]`, `-1.5` and `1 + 2` all
//! fold.
//!
//! An expression that reads a column folds to nothing and stays with the
//! engine. So does any expression that holds a function call. The folder
//! turns an object or duration result into text, which the engine keeps
//! typed. The `VALUES` path resolves those calls through its own object and
//! geometry rules first, and an assignment has no such step.

use nodedb_crs::CrsContext;

use super::const_fold::fold_constant_default;
use crate::error::Result;
use crate::types::{SqlExpr, SqlValue};

/// The value `expr` folds to at plan time, or `None` when the engine
/// evaluates it.
///
/// A constant whose evaluation fails, such as `1 / 0`, is an error here, as
/// it is in a `VALUES` cell.
pub(super) fn fold_write_constant(
    expr: &SqlExpr,
    crs: &CrsContext<'_>,
) -> Result<Option<SqlValue>> {
    if !is_call_free(expr) {
        return Ok(None);
    }
    fold_constant_default(expr, crs)
}

/// Whether `expr` is built only from the shapes the folder evaluates without
/// a function call.
///
/// Every shape the folder never folds returns `false`, so the fold is
/// skipped for it.
fn is_call_free(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Literal(_) => true,
        SqlExpr::ArrayLiteral(items) => items.iter().all(is_call_free),
        SqlExpr::UnaryOp { expr, .. } | SqlExpr::Cast { expr, .. } => is_call_free(expr),
        SqlExpr::BinaryOp { left, right, .. } => is_call_free(left) && is_call_free(right),
        SqlExpr::Column { .. }
        | SqlExpr::Function { .. }
        | SqlExpr::Case { .. }
        | SqlExpr::Subquery(_)
        | SqlExpr::Wildcard
        | SqlExpr::IsNull { .. }
        | SqlExpr::InList { .. }
        | SqlExpr::QuantifiedCompare { .. }
        | SqlExpr::Between { .. }
        | SqlExpr::Like { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BinaryOp, UnaryOp};

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    fn decimal(text: &str) -> SqlValue {
        SqlValue::Decimal(
            rust_decimal::Decimal::from_str_exact(text).expect("test decimal literal parses"),
        )
    }

    #[test]
    fn a_constant_array_folds_to_an_array_value() {
        let expr = SqlExpr::ArrayLiteral(vec![
            SqlExpr::Literal(decimal("0.0")),
            SqlExpr::Literal(decimal("1.0")),
        ]);
        assert_eq!(
            fold_write_constant(&expr, &crs()).expect("folds"),
            Some(SqlValue::Array(vec![decimal("0.0"), decimal("1.0")]))
        );
    }

    #[test]
    fn a_negated_literal_folds() {
        let expr = SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: Box::new(SqlExpr::Literal(decimal("1.5"))),
        };
        assert_eq!(
            fold_write_constant(&expr, &crs()).expect("folds"),
            Some(decimal("-1.5"))
        );
    }

    #[test]
    fn a_column_read_stays_with_the_engine() {
        let expr = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "n".into(),
            }),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        };
        assert_eq!(fold_write_constant(&expr, &crs()).expect("no error"), None);
    }

    #[test]
    fn a_function_call_stays_with_the_engine() {
        let expr = SqlExpr::ArrayLiteral(vec![SqlExpr::Function {
            name: "abs".into(),
            args: vec![SqlExpr::Literal(SqlValue::Int(-1))],
            distinct: false,
        }]);
        assert_eq!(fold_write_constant(&expr, &crs()).expect("no error"), None);
    }
}
