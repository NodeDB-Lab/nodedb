// SPDX-License-Identifier: Apache-2.0

//! Null-safe comparison and boolean tests: `IS [NOT] DISTINCT FROM`,
//! `IS [NOT] TRUE`, `IS [NOT] FALSE` and `IS [NOT] UNKNOWN`.
//!
//! None of these forms is ever NULL. Each converts to one node that reads
//! its operands once, so a volatile operand such as `nextval` runs once.
//!
//! - `a IS DISTINCT FROM b` is [`BinaryOp::IsDistinctFrom`].
//! - `x IS TRUE` is `x IS NOT DISTINCT FROM TRUE`, and `x IS NOT TRUE` is
//!   `x IS DISTINCT FROM TRUE`. `FALSE` follows the same rule.
//! - `x IS UNKNOWN` is `x IS NULL`, and `x IS NOT UNKNOWN` is
//!   `x IS NOT NULL`.
//!
//! The operand of a boolean test is boolean, as in PostgreSQL. An operand
//! whose type is known at plan time and is not boolean is SQLSTATE `42804`.
//! A bare string literal is an untyped constant, so it reads as a boolean.

use sqlparser::ast::Expr;

use nodedb_query::CastType;

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::resolver::expr::int_width::int_width_of;
use crate::types::*;

use super::entry::convert_expr_depth;

/// The truth value a boolean test checks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    /// The SQL keyword after `IS` or `IS NOT`.
    fn keyword(self) -> &'static str {
        match self {
            Self::True => "TRUE",
            Self::False => "FALSE",
            Self::Unknown => "UNKNOWN",
        }
    }
}

/// `left IS DISTINCT FROM right`, or `IS NOT DISTINCT FROM` when `negated`.
pub(super) fn convert_is_distinct(
    left: &Expr,
    right: &Expr,
    negated: bool,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    Ok(SqlExpr::BinaryOp {
        left: Box::new(convert_expr_depth(left, depth, scope)?),
        op: distinct_op(negated),
        right: Box::new(convert_expr_depth(right, depth, scope)?),
    })
}

/// `inner IS truth`, or `inner IS NOT truth` when `negated`.
pub(super) fn convert_is_truth(
    inner: &Expr,
    truth: Truth,
    negated: bool,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    let operand = boolean_operand(
        convert_expr_depth(inner, depth, scope)?,
        scope,
        |type_name| {
            let not = if negated { "NOT " } else { "" };
            format!(
                "argument of IS {not}{} must be type boolean, not type {type_name}",
                truth.keyword()
            )
        },
    )?;
    let value = match truth {
        Truth::True => true,
        Truth::False => false,
        Truth::Unknown => {
            return Ok(SqlExpr::IsNull {
                expr: Box::new(operand),
                negated,
            });
        }
    };
    Ok(SqlExpr::BinaryOp {
        left: Box::new(operand),
        op: distinct_op(!negated),
        right: Box::new(SqlExpr::Literal(SqlValue::Bool(value))),
    })
}

/// `IS DISTINCT FROM`, or `IS NOT DISTINCT FROM` when `negated`.
fn distinct_op(negated: bool) -> BinaryOp {
    if negated {
        BinaryOp::IsNotDistinctFrom
    } else {
        BinaryOp::IsDistinctFrom
    }
}

/// `operand` typed as a boolean.
///
/// A bare string literal becomes its cast to `BOOLEAN`. An operand of a
/// known other type is `42804`, with the detail `message` builds from the
/// type name.
fn boolean_operand(
    operand: SqlExpr,
    scope: &ColumnScope<'_>,
    message: impl FnOnce(&str) -> String,
) -> Result<SqlExpr> {
    if let SqlExpr::Literal(SqlValue::String(_)) = operand {
        return Ok(SqlExpr::Cast {
            expr: Box::new(operand),
            to_type: "BOOLEAN".into(),
        });
    }
    match known_non_boolean_type(&operand, scope) {
        Some(type_name) => Err(SqlError::DatatypeMismatch {
            detail: message(type_name),
        }),
        None => Ok(operand),
    }
}

/// The PostgreSQL type name of `expr` when plan time knows it and it is not
/// boolean. `None` when the type is boolean or not known.
fn known_non_boolean_type(expr: &SqlExpr, scope: &ColumnScope<'_>) -> Option<&'static str> {
    if let Some(width) = int_width_of(expr, scope) {
        return Some(width.type_name());
    }
    match expr {
        SqlExpr::Literal(value) => literal_type(value),
        SqlExpr::Column { table, name } => {
            declared_type(&scope.declared_column(table.as_deref(), name)?.data_type)
        }
        SqlExpr::Cast { to_type, .. } => cast_type(&CastType::from_type_name(to_type)?),
        SqlExpr::BinaryOp {
            op: BinaryOp::Concat,
            ..
        } => Some("text"),
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod,
            right,
        } => arithmetic_type(
            known_non_boolean_type(left, scope),
            known_non_boolean_type(right, scope),
        ),
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr,
        } => known_non_boolean_type(expr, scope),
        _ => None,
    }
}

/// The type of numeric arithmetic over operands of types `left` and
/// `right`. A float operand makes it float8, else a numeric operand makes
/// it numeric.
fn arithmetic_type(
    left: Option<&'static str>,
    right: Option<&'static str>,
) -> Option<&'static str> {
    let either = |name: &str| left == Some(name) || right == Some(name);
    if either("double precision") {
        Some("double precision")
    } else if either("numeric") {
        Some("numeric")
    } else {
        None
    }
}

/// The type name of a literal that is not boolean. NULL and a string are
/// untyped, so they are `None`.
fn literal_type(value: &SqlValue) -> Option<&'static str> {
    match value {
        SqlValue::Bool(_) | SqlValue::Null | SqlValue::String(_) => None,
        other => Some(other.pg_type_name()),
    }
}

/// The type name of a declared column type that is not boolean.
fn declared_type(data_type: &SqlDataType) -> Option<&'static str> {
    Some(match data_type {
        SqlDataType::Bool | SqlDataType::Unknown => return None,
        SqlDataType::Int64 => "bigint",
        SqlDataType::Float64 => "double precision",
        SqlDataType::String => "text",
        SqlDataType::Bytes => "bytea",
        SqlDataType::Timestamp => "timestamp without time zone",
        SqlDataType::Timestamptz => "timestamp with time zone",
        SqlDataType::Decimal(_) => "numeric",
        SqlDataType::Uuid => "uuid",
        SqlDataType::Vector(_) => "vector",
        SqlDataType::Geometry => "geometry",
        SqlDataType::Json => "json",
        SqlDataType::Duration => "interval",
    })
}

/// The type name of a cast target that is not boolean.
fn cast_type(cast: &CastType) -> Option<&'static str> {
    Some(match cast {
        CastType::Bool => return None,
        CastType::Int => "bigint",
        CastType::Int2 => "smallint",
        CastType::Int4 => "integer",
        CastType::Float => "double precision",
        CastType::String => "text",
        CastType::Decimal(_) => "numeric",
        CastType::Uuid => "uuid",
        CastType::Timestamp => "timestamp without time zone",
        CastType::Timestamptz => "timestamp with time zone",
        CastType::Duration => "interval",
        CastType::Json => "json",
        CastType::Jsonb => "jsonb",
        CastType::Date => "date",
    })
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::resolver::ColumnScope;
    use crate::resolver::expr::convert::entry::tests::first_select_expr;
    use crate::resolver::expr::convert_expr;
    use crate::types::*;

    fn convert(sql: &str) -> crate::error::Result<SqlExpr> {
        convert_expr(&first_select_expr(sql), &ColumnScope::Unchecked)
    }

    fn lowered(sql: &str) -> SqlExpr {
        convert(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    fn is_column(expr: &SqlExpr, want: &str) -> bool {
        matches!(expr, SqlExpr::Column { table: None, name } if name == want)
    }

    /// Whether `expr` is `column op right`, with `right` a column when
    /// `Err` and a boolean literal when `Ok`.
    fn is_binary(
        expr: &SqlExpr,
        column: &str,
        want_op: BinaryOp,
        right: Result<bool, &str>,
    ) -> bool {
        let SqlExpr::BinaryOp { left, op, right: r } = expr else {
            return false;
        };
        let right_matches = match right {
            Ok(value) => matches!(r.as_ref(), SqlExpr::Literal(SqlValue::Bool(b)) if *b == value),
            Err(name) => is_column(r, name),
        };
        is_column(left, column) && *op == want_op && right_matches
    }

    #[test]
    fn is_distinct_from_is_one_binary_node() {
        let expr = lowered("SELECT a IS DISTINCT FROM b FROM t");
        assert!(
            is_binary(&expr, "a", BinaryOp::IsDistinctFrom, Err("b")),
            "{expr:?}"
        );
        let expr = lowered("SELECT a IS NOT DISTINCT FROM b FROM t");
        assert!(
            is_binary(&expr, "a", BinaryOp::IsNotDistinctFrom, Err("b")),
            "{expr:?}"
        );
    }

    #[test]
    fn truth_tests_compare_null_safely_with_a_boolean() {
        for (sql, op, value) in [
            ("SELECT x IS TRUE FROM t", BinaryOp::IsNotDistinctFrom, true),
            (
                "SELECT x IS NOT TRUE FROM t",
                BinaryOp::IsDistinctFrom,
                true,
            ),
            (
                "SELECT x IS FALSE FROM t",
                BinaryOp::IsNotDistinctFrom,
                false,
            ),
            (
                "SELECT x IS NOT FALSE FROM t",
                BinaryOp::IsDistinctFrom,
                false,
            ),
        ] {
            let expr = lowered(sql);
            assert!(is_binary(&expr, "x", op, Ok(value)), "{sql}: {expr:?}");
        }
    }

    #[test]
    fn is_unknown_is_is_null() {
        for (sql, want) in [
            ("SELECT x IS UNKNOWN FROM t", false),
            ("SELECT x IS NOT UNKNOWN FROM t", true),
        ] {
            let expr = lowered(sql);
            assert!(
                matches!(&expr, SqlExpr::IsNull { expr, negated } if is_column(expr, "x") && *negated == want),
                "{sql}: {expr:?}"
            );
        }
    }

    #[test]
    fn a_non_boolean_truth_test_operand_is_a_datatype_mismatch() {
        for (sql, detail) in [
            (
                "SELECT 1 IS TRUE",
                "argument of IS TRUE must be type boolean, not type integer",
            ),
            (
                "SELECT 1.5 IS NOT FALSE",
                "argument of IS NOT FALSE must be type boolean, not type numeric",
            ),
            (
                "SELECT ('a' || 'b') IS UNKNOWN",
                "argument of IS UNKNOWN must be type boolean, not type text",
            ),
            (
                "SELECT CAST(x AS BIGINT) IS TRUE FROM t",
                "argument of IS TRUE must be type boolean, not type bigint",
            ),
            (
                "SELECT (1.5 + 1) IS TRUE",
                "argument of IS TRUE must be type boolean, not type numeric",
            ),
        ] {
            match convert(sql) {
                Err(SqlError::DatatypeMismatch { detail: got }) => {
                    assert_eq!(got, detail, "{sql}")
                }
                other => panic!("{sql}: expected DatatypeMismatch, got {other:?}"),
            }
        }
    }

    #[test]
    fn boolean_and_untyped_operands_pass() {
        for sql in [
            "SELECT true IS TRUE",
            "SELECT NULL IS TRUE",
            "SELECT (1 = 1) IS FALSE",
            "SELECT x IS TRUE FROM t",
        ] {
            assert!(convert(sql).is_ok(), "{sql}");
        }
        let expr = lowered("SELECT 't' IS TRUE");
        let SqlExpr::BinaryOp { left, op, .. } = &expr else {
            panic!("expected a binary node, got {expr:?}");
        };
        assert_eq!(*op, BinaryOp::IsNotDistinctFrom);
        assert!(
            matches!(left.as_ref(), SqlExpr::Cast { to_type, .. } if to_type == "BOOLEAN"),
            "{expr:?}"
        );
    }
}
