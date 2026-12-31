// SPDX-License-Identifier: Apache-2.0

//! Plan-time typing of arithmetic, as PostgreSQL types it.
//!
//! A `text` operand has no arithmetic. An untyped literal beside a number is
//! read as that number. An operand with no declared type, which is every field
//! of a schemaless collection, is left to the row evaluator.

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::types::{BinaryOp, SqlExpr};

use super::operand_type::{CompareClass, OperandType, PgType, operand_type};
use super::resolve::coerce_untyped;

/// Decide `left <op> right` for an arithmetic `op`. Any other operator passes.
pub(super) fn type_arithmetic(
    op: BinaryOp,
    left: &mut SqlExpr,
    right: &mut SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    let symbol = match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        BinaryOp::Mul => "*",
        BinaryOp::Div => "/",
        BinaryOp::Mod => "%",
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => return Ok(()),
    };
    let undefined = |left: &'static str, right: &'static str| SqlError::UndefinedOperator {
        op: symbol,
        left,
        right,
    };
    match (operand_type(left, scope), operand_type(right, scope)) {
        (OperandType::Typed(a), OperandType::Typed(b)) if is_text(a) || is_text(b) => {
            Err(undefined(a.name, b.name))
        }
        (OperandType::Typed(a), OperandType::Untyped) if is_text(a) => {
            Err(undefined(a.name, "unknown"))
        }
        (OperandType::Untyped, OperandType::Typed(b)) if is_text(b) => {
            Err(undefined("unknown", b.name))
        }
        // The literal is checked and kept as written.
        (OperandType::Typed(number), OperandType::Untyped) if is_number(number) => {
            coerce_untyped(right, number, true)
        }
        (OperandType::Untyped, OperandType::Typed(number)) if is_number(number) => {
            coerce_untyped(left, number, true)
        }
        _ => Ok(()),
    }
}

/// Refuse `- inner` over a `text` operand.
pub(super) fn type_negation(inner: &SqlExpr, scope: &ColumnScope<'_>) -> Result<()> {
    match operand_type(inner, scope) {
        OperandType::Typed(t) if is_text(t) => Err(SqlError::UndefinedFunctionSignature {
            detail: format!("operator does not exist: - {}", t.name),
        }),
        OperandType::Typed(_) | OperandType::Untyped | OperandType::Unknown => Ok(()),
    }
}

fn is_text(t: PgType) -> bool {
    t.class == CompareClass::Text
}

fn is_number(t: PgType) -> bool {
    t.class == CompareClass::Numeric
}
