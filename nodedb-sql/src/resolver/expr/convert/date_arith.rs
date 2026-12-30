// SPDX-License-Identifier: Apache-2.0

//! `+` and `-` over a `DATE` operand. A date is the text `YYYY-MM-DD` at run
//! time, so the planner, which knows the type, picks the operation.

use nodedb_types::NdbDuration;
use sqlparser::ast::{DataType, Expr};

use crate::error::{Result, SqlError};
use crate::planner::compare_type::{CompareClass, OperandType, operand_type};
use crate::resolver::ColumnScope;
use crate::types::{BinaryOp, SqlExpr, SqlValue};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// What `left <op> right` plans to.
pub(super) enum DateArith {
    /// The whole expression.
    Lowered(SqlExpr),
    /// The operands of the plain operator.
    Operands(SqlExpr, SqlExpr),
}

/// `date - date` is a number of days. `date + n` and `date - n` move by `n`
/// days and stay a date. Beside an interval or an instant a date is its
/// midnight. Two dates have no sum.
pub(super) fn lower_date_arith(
    left: SqlExpr,
    op: BinaryOp,
    right: SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<DateArith> {
    let symbol = match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        _ => return Ok(DateArith::Operands(left, right)),
    };
    Ok(match (is_date(&left), is_date(&right)) {
        (false, false) => DateArith::Operands(left, right),
        (true, true) if op == BinaryOp::Sub => DateArith::Lowered(SqlExpr::Function {
            name: "pg_date_diff".into(),
            args: vec![left, right],
            distinct: false,
        }),
        (true, true) => {
            return Err(SqlError::UndefinedOperator {
                op: symbol,
                left: "date",
                right: "date",
            });
        }
        (true, false) if is_number(&right, scope) => DateArith::Lowered(moved(left, op, right)),
        (false, true) if op == BinaryOp::Add && is_number(&left, scope) => {
            DateArith::Lowered(moved(right, op, left))
        }
        (true, false) => DateArith::Operands(cast(left, "TIMESTAMP"), right),
        (false, true) => DateArith::Operands(left, cast(right, "TIMESTAMP")),
    })
}

/// `converted` cast to `DATE` when `written` is a `DATE '...'` literal. The
/// literal converts to plain text, which a comparison coerces to the type of
/// its other side. An operator needs the type the text was written with.
pub(super) fn mark_date_literal(written: &Expr, converted: SqlExpr) -> SqlExpr {
    match written {
        Expr::Nested(inner) => mark_date_literal(inner, converted),
        Expr::TypedString(literal) if literal.data_type == DataType::Date => {
            cast(converted, "DATE")
        }
        _ => converted,
    }
}

/// `date` moved by `days` days.
fn moved(date: SqlExpr, op: BinaryOp, days: SqlExpr) -> SqlExpr {
    let span = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(SqlValue::Duration(
            NdbDuration::from_micros(MICROS_PER_DAY),
        ))),
        op: BinaryOp::Mul,
        right: Box::new(days),
    };
    cast(
        SqlExpr::BinaryOp {
            left: Box::new(cast(date, "TIMESTAMP")),
            op,
            right: Box::new(span),
        },
        "DATE",
    )
}

fn cast(expr: SqlExpr, to_type: &str) -> SqlExpr {
    SqlExpr::Cast {
        expr: Box::new(expr),
        to_type: to_type.into(),
    }
}

fn is_date(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Cast { to_type, .. } => to_type.trim().eq_ignore_ascii_case("date"),
        SqlExpr::Function { name, .. } => name.eq_ignore_ascii_case("current_date"),
        _ => false,
    }
}

fn is_number(expr: &SqlExpr, scope: &ColumnScope<'_>) -> bool {
    matches!(
        operand_type(expr, scope),
        OperandType::Typed(pg) if pg.class == CompareClass::Numeric
    )
}
