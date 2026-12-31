// SPDX-License-Identifier: Apache-2.0

//! Decide every comparison of a converted expression at plan time, as
//! PostgreSQL does.
//!
//! - Two typed operands of one family compare. Two typed operands of
//!   different families are [`SqlError::UndefinedOperator`], SQLSTATE
//!   `42883`.
//! - An untyped string literal against a typed operand reads as that type,
//!   through the type's input syntax. Text that spells no value of the type
//!   is SQLSTATE `22P02`, `22007` for an instant, or `22003` past an
//!   integer width.
//! - A numeric literal against an instant is epoch milliseconds. Every write
//!   path reads an integer time literal so.
//! - An operand with no plan-time type defers the pair to the runtime
//!   comparison, `nodedb_types::Value::sql_order`.
//!
//! Primary-key columns follow the same comparison typing rules as non-key
//! columns: untyped string literals coerce to the key's declared type (so
//! `PointGet` and every scan/filter/join/DML path agree), and invalid text
//! fails with SQLSTATE `22P02` (or `22007` / `22003`).
//!
//! Two numeric operands of one class compare at run time as they are. Every
//! engine stores a decimal typed, so `1.5 = 1.50` holds there.

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::types::{BinaryOp, ColumnInfo, SqlDataType, SqlExpr, SqlValue, UnaryOp};

use super::operand_type::{
    CompareClass, OperandType, PgType, column_type, operand_type, widen_pg_type,
};
use crate::planner::fold_value::ndb_to_sql_value;

/// Type every comparison and arithmetic operator in `expr`, in place.
///
/// Reaches comparisons under `AND`, `OR`, `NOT`, arithmetic, function
/// arguments, `CASE`, `IN`, `BETWEEN` and `IS [NOT] DISTINCT FROM`. A
/// subquery is planned in its own scope and is not entered.
pub fn type_comparisons(expr: &mut SqlExpr, scope: &ColumnScope<'_>) -> Result<()> {
    match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            type_comparisons(left, scope)?;
            type_comparisons(right, scope)?;
            if *op == BinaryOp::Concat {
                return type_concat(left, right, scope);
            }
            match comparison_symbol(*op) {
                Some(symbol) => resolve_pair(symbol, left, right, scope),
                None => super::arithmetic::type_arithmetic(*op, left, right, scope),
            }
        }
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: inner,
        } => {
            type_comparisons(inner, scope)?;
            super::arithmetic::type_negation(inner, scope)
        }
        SqlExpr::Between {
            expr: target,
            low,
            high,
            ..
        } => {
            type_comparisons(target, scope)?;
            type_comparisons(low, scope)?;
            type_comparisons(high, scope)?;
            resolve_pair(">=", target, low, scope)?;
            resolve_pair("<=", target, high, scope)
        }
        SqlExpr::InList {
            expr: target, list, ..
        } => {
            type_comparisons(target, scope)?;
            for item in list.iter_mut() {
                type_comparisons(item, scope)?;
                resolve_pair("=", target, item, scope)?;
            }
            Ok(())
        }
        SqlExpr::QuantifiedCompare {
            left, op, right, ..
        } => resolve_quantified(comparison_symbol(*op).unwrap_or("="), left, right, scope),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(operand) = operand.as_deref_mut() {
                type_comparisons(operand, scope)?;
            }
            for (when, then) in when_then.iter_mut() {
                type_comparisons(when, scope)?;
                type_comparisons(then, scope)?;
                if let Some(operand) = operand.as_deref_mut() {
                    resolve_pair("=", operand, when, scope)?;
                }
            }
            if let Some(else_expr) = else_expr.as_deref_mut() {
                type_comparisons(else_expr, scope)?;
            }
            type_case_results(when_then, else_expr.as_deref_mut(), scope)
        }
        SqlExpr::UnaryOp { expr: inner, .. }
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => type_comparisons(inner, scope),
        SqlExpr::Like { expr, pattern, .. } => {
            type_comparisons(expr, scope)?;
            type_comparisons(pattern, scope)
        }
        SqlExpr::Function { name, args, .. } => {
            super::function_call::type_function_call(name, args, scope)
        }
        SqlExpr::ArrayLiteral(args) => {
            for arg in args.iter_mut() {
                type_comparisons(arg, scope)?;
            }
            Ok(())
        }
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {
            Ok(())
        }
    }
}

/// Resolve and type-check `left <op> ANY|ALL(right)`.
///
/// If `right` is an untyped string literal, parse it using PostgreSQL `{...}`
/// array text syntax into `SqlExpr::ArrayLiteral` (failing with SQLSTATE 22P02
/// if malformed), then type-check every array element against `left`.
fn resolve_quantified(
    symbol: &'static str,
    left: &mut SqlExpr,
    right: &mut SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    type_comparisons(left, scope)?;
    type_comparisons(right, scope)?;

    if let SqlExpr::Literal(SqlValue::String(text)) = right {
        let items = nodedb_types::pg_array_text::parse_pg_array(text).map_err(|_| {
            SqlError::InvalidTextRepresentation {
                type_name: "anyarray",
                text: text.clone(),
            }
        })?;
        *right = pg_array_items_to_sql_expr(items);
    } else if let SqlExpr::Literal(SqlValue::Array(vals)) = right {
        let taken = std::mem::take(vals);
        *right = SqlExpr::ArrayLiteral(taken.into_iter().map(SqlExpr::Literal).collect());
    }

    match right {
        SqlExpr::ArrayLiteral(elems) => resolve_quantified_elements(symbol, left, elems, scope),
        SqlExpr::Literal(SqlValue::Null) => Ok(()),
        other => {
            if let OperandType::Typed(pg_ty) = operand_type(other, scope)
                && pg_ty.class != CompareClass::Array
            {
                return Err(SqlError::DatatypeMismatch {
                    detail: "op ANY/ALL (array) requires array on right side".into(),
                });
            }
            Ok(())
        }
    }
}

fn pg_array_items_to_sql_expr(items: Vec<nodedb_types::pg_array_text::PgArrayItem>) -> SqlExpr {
    use nodedb_types::pg_array_text::PgArrayItem;
    let elems = items
        .into_iter()
        .map(|item| match item {
            PgArrayItem::Null => SqlExpr::Literal(SqlValue::Null),
            PgArrayItem::Text(s) => SqlExpr::Literal(SqlValue::String(s)),
            PgArrayItem::Array(sub) => pg_array_items_to_sql_expr(sub),
        })
        .collect();
    SqlExpr::ArrayLiteral(elems)
}

fn resolve_quantified_elements(
    symbol: &'static str,
    left: &mut SqlExpr,
    elems: &mut [SqlExpr],
    scope: &ColumnScope<'_>,
) -> Result<()> {
    for elem in elems.iter_mut() {
        match elem {
            SqlExpr::ArrayLiteral(sub) => {
                resolve_quantified_elements(symbol, left, sub, scope)?;
            }
            other => resolve_pair(symbol, left, other, scope)?,
        }
    }
    Ok(())
}

/// Coerce an untyped string literal concatenated with a `BYTEA` operand
/// (`bin || E'\\x01'` or `E'\\x01' || bin`) through `bytea` input parsing so
/// runtime evaluation receives `Value::Bytes` on both sides.
fn type_concat(left: &mut SqlExpr, right: &mut SqlExpr, scope: &ColumnScope<'_>) -> Result<()> {
    match (operand_type(left, scope), operand_type(right, scope)) {
        (OperandType::Typed(a), OperandType::Untyped) if a.class == CompareClass::Bytes => {
            coerce_untyped(right, a, false)
        }
        (OperandType::Untyped, OperandType::Typed(b)) if b.class == CompareClass::Bytes => {
            coerce_untyped(left, b, false)
        }
        _ => Ok(()),
    }
}

/// The PostgreSQL operator a comparison runs as, for an error message.
/// `IS [NOT] DISTINCT FROM` runs the `=` operator. `None` for an operator
/// that is no comparison.
fn comparison_symbol(op: BinaryOp) -> Option<&'static str> {
    match op {
        BinaryOp::Eq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom => Some("="),
        BinaryOp::Ne => Some("<>"),
        BinaryOp::Gt => Some(">"),
        BinaryOp::Ge => Some(">="),
        BinaryOp::Lt => Some("<"),
        BinaryOp::Le => Some("<="),
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat => None,
    }
}

/// Decide `left <symbol> right`, coercing an untyped or epoch literal and
/// casting a `numeric` column in place.
pub(super) fn resolve_pair(
    symbol: &'static str,
    left: &mut SqlExpr,
    right: &mut SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    resolve_pair_with_pk(symbol, left, right, scope, true, operand_type)
}

pub(super) fn type_nullif_pair(
    left: &mut SqlExpr,
    right: &mut SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    resolve_pair_with_pk(
        "=",
        left,
        right,
        scope,
        false,
        super::function_call::function_arg_type,
    )
}

/// Harmonize untyped string literals in `GREATEST`, `LEAST`, and `COALESCE`
/// against the common widened type of their typed arguments.
pub(super) fn type_common_exprs(exprs: &mut [SqlExpr], scope: &ColumnScope<'_>) -> Result<()> {
    let Some(target) = common_branch_target(exprs.iter(), scope) else {
        return Ok(());
    };
    for expr in exprs {
        if matches!(expr, SqlExpr::Literal(SqlValue::String(_))) {
            coerce_untyped(expr, target, false)?;
        }
    }
    Ok(())
}

/// Harmonize untyped string literals across `CASE` `THEN` and `ELSE` branches
/// against the common widened type of the typed result branches.
fn type_case_results(
    when_then: &mut [(SqlExpr, SqlExpr)],
    else_expr: Option<&mut SqlExpr>,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    let target = {
        let iter = when_then
            .iter()
            .map(|(_, then)| then)
            .chain(else_expr.as_deref());
        common_branch_target(iter, scope)
    };
    let Some(target) = target else {
        return Ok(());
    };
    for (_, then) in when_then.iter_mut() {
        if matches!(then, SqlExpr::Literal(SqlValue::String(_))) {
            coerce_untyped(then, target, false)?;
        }
    }
    if let Some(else_expr) = else_expr
        && matches!(else_expr, SqlExpr::Literal(SqlValue::String(_)))
    {
        coerce_untyped(else_expr, target, false)?;
    }
    Ok(())
}

/// The common widened [`PgType`] shared by every typed expression in `exprs`.
/// Returns `None` when no expression has a known type or when typed
/// expressions belong to incompatible families.
fn common_branch_target<'a>(
    exprs: impl Iterator<Item = &'a SqlExpr>,
    scope: &ColumnScope<'_>,
) -> Option<PgType> {
    let mut shared: Option<PgType> = None;
    for expr in exprs {
        if matches!(expr, SqlExpr::Literal(SqlValue::Null)) {
            continue;
        }
        let OperandType::Typed(pg) = super::function_call::function_arg_type(expr, scope) else {
            continue;
        };
        shared = match shared {
            None => Some(pg),
            Some(acc) => Some(widen_pg_type(acc, pg)?),
        };
    }
    shared
}

fn resolve_pair_with_pk(
    symbol: &'static str,
    left: &mut SqlExpr,
    right: &mut SqlExpr,
    scope: &ColumnScope<'_>,
    keep_pk_literal: bool,
    type_of: fn(&SqlExpr, &ColumnScope<'_>) -> OperandType,
) -> Result<()> {
    match (type_of(left, scope), type_of(right, scope)) {
        (OperandType::Typed(a), OperandType::Typed(b)) => {
            if a.class == b.class {
                return Ok(());
            }
            let read = if a.class == CompareClass::Instant && b.class == CompareClass::Numeric {
                epoch_literal(right, a)?
            } else if a.class == CompareClass::Numeric && b.class == CompareClass::Instant {
                epoch_literal(left, b)?
            } else {
                false
            };
            if read {
                Ok(())
            } else {
                Err(undefined(symbol, a, b))
            }
        }
        (OperandType::Untyped, OperandType::Typed(target)) => {
            let _ = keep_pk_literal;
            coerce_untyped(left, target, false)
        }
        (OperandType::Typed(target), OperandType::Untyped) => {
            let _ = keep_pk_literal;
            coerce_untyped(right, target, false)
        }
        (
            OperandType::Untyped | OperandType::Unknown,
            OperandType::Untyped | OperandType::Unknown,
        )
        | (OperandType::Typed(_), OperandType::Unknown)
        | (OperandType::Unknown, OperandType::Typed(_)) => Ok(()),
    }
}

/// `instant + interval` and `instant - interval`, in either order, with the
/// interval operand cast to its type. The type of a column is known here and
/// not where the result column is announced, and the cast names it there.
pub(crate) fn mark_interval_operand(
    left: SqlExpr,
    op: BinaryOp,
    right: SqlExpr,
    scope: &ColumnScope<'_>,
) -> (SqlExpr, SqlExpr) {
    if !matches!(op, BinaryOp::Add | BinaryOp::Sub) {
        return (left, right);
    }
    let class = |expr: &SqlExpr| match operand_type(expr, scope) {
        OperandType::Typed(pg) => Some(pg.class),
        OperandType::Untyped | OperandType::Unknown => None,
    };
    let mark = |expr: SqlExpr| match expr {
        SqlExpr::Column { .. } => SqlExpr::Cast {
            expr: Box::new(expr),
            to_type: "DURATION".into(),
        },
        other => other,
    };
    match (class(&left), class(&right)) {
        (Some(CompareClass::Instant), Some(CompareClass::Interval)) => (left, mark(right)),
        (Some(CompareClass::Interval), Some(CompareClass::Instant)) => (mark(left), right),
        _ => (left, right),
    }
}

/// Refuse `number + interval` and `number - interval`, in either order: no
/// such operator exists. A number of epoch units has no unit the interval
/// can convert to.
pub(crate) fn refuse_number_with_interval(
    left: &SqlExpr,
    op: BinaryOp,
    right: &SqlExpr,
    scope: &ColumnScope<'_>,
) -> Result<()> {
    let symbol = match op {
        BinaryOp::Add => "+",
        BinaryOp::Sub => "-",
        _ => return Ok(()),
    };
    if let (OperandType::Typed(l), OperandType::Typed(r)) =
        (operand_type(left, scope), operand_type(right, scope))
        && matches!(
            (l.class, r.class),
            (CompareClass::Numeric, CompareClass::Interval)
                | (CompareClass::Interval, CompareClass::Numeric)
        )
    {
        return Err(undefined(symbol, l, r));
    }
    Ok(())
}

pub(super) fn undefined(op: &'static str, left: PgType, right: PgType) -> SqlError {
    SqlError::UndefinedOperator {
        op,
        left: left.name,
        right: right.name,
    }
}

/// Replace a numeric literal `number` compared with the instant `instant`
/// by the instant it names in epoch milliseconds. `false` when `number` is no
/// literal: such an operand has no instant reading.
fn epoch_literal(number: &mut SqlExpr, instant: PgType) -> Result<bool> {
    let SqlExpr::Literal(value) = number else {
        return Ok(false);
    };
    let declared = if instant.cast == Some(nodedb_query::CastType::Timestamptz) {
        SqlDataType::Timestamptz
    } else {
        SqlDataType::Timestamp
    };
    let taken = std::mem::replace(value, SqlValue::Null);
    *value = crate::planner::declared_type_coerce::coerce_value("literal", taken, &declared)?;
    Ok(true)
}

/// Read the untyped literal `expr` as `target`. `keep` checks the text and
/// keeps it as written.
pub(super) fn coerce_untyped(expr: &mut SqlExpr, target: PgType, keep: bool) -> Result<()> {
    let SqlExpr::Literal(SqlValue::String(text)) = expr else {
        return Ok(());
    };
    let typed = read_untyped(text, target)?;
    if !keep {
        *expr = SqlExpr::Literal(typed);
    }
    Ok(())
}

/// The value of type `target` the text `text` spells, through the type's
/// input syntax: the cast `CAST(text AS target)` the row evaluator runs.
pub(crate) fn read_untyped(text: &str, target: PgType) -> Result<SqlValue> {
    match target.class {
        CompareClass::Text | CompareClass::Ulid | CompareClass::Json | CompareClass::Geometry => {
            return Ok(SqlValue::String(text.to_owned()));
        }
        CompareClass::Array => {
            return Err(SqlError::InvalidTextRepresentation {
                type_name: "anyarray",
                text: text.to_owned(),
            });
        }
        CompareClass::Bytes => {
            return nodedb_types::bytea_text::parse_bytea_text(text)
                .map(SqlValue::Bytes)
                .ok_or_else(|| SqlError::InvalidTextRepresentation {
                    type_name: "bytea",
                    text: text.to_owned(),
                });
        }
        CompareClass::Interval => {
            return nodedb_types::NdbDuration::parse(text)
                .map(SqlValue::Duration)
                .ok_or_else(|| SqlError::InvalidTextRepresentation {
                    type_name: "interval",
                    text: text.to_owned(),
                });
        }
        CompareClass::Numeric | CompareClass::Bool | CompareClass::Instant | CompareClass::Uuid => {
        }
    }
    let Some(cast) = target.cast else {
        return Ok(SqlValue::String(text.to_owned()));
    };
    let value = nodedb_types::Value::String(text.to_owned());
    match nodedb_query::cast::eval_cast(&value, &cast) {
        Ok(read) => Ok(ndb_to_sql_value(read)),
        Err(e) => Ok(crate::planner::const_fold::eval_failure(e)?
            .unwrap_or_else(|| SqlValue::String(text.to_owned()))),
    }
}

/// The value a literal compared with `column` reads as, by the rule
/// [`type_comparisons`] applies to a query literal. `symbol` names the
/// operator for an error. A literal of a family the column does not compare
/// with is `42883`.
pub fn coerce_column_literal(
    column: &ColumnInfo,
    symbol: &'static str,
    value: SqlValue,
) -> Result<SqlValue> {
    let OperandType::Typed(target) = column_type(column) else {
        return Ok(value);
    };
    match super::operand_type::literal_type(&value) {
        OperandType::Untyped => {
            let SqlValue::String(text) = &value else {
                return Ok(value);
            };
            read_untyped(text, target)
        }
        OperandType::Typed(literal) if literal.class == target.class => Ok(value),
        OperandType::Typed(literal)
            if target.class == CompareClass::Instant && literal.class == CompareClass::Numeric =>
        {
            let mut expr = SqlExpr::Literal(value);
            epoch_literal(&mut expr, target)?;
            let SqlExpr::Literal(value) = expr else {
                return Err(undefined(symbol, target, literal));
            };
            Ok(value)
        }
        OperandType::Typed(literal) => Err(undefined(symbol, target, literal)),
        OperandType::Unknown => Ok(value),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::datetime::NdbDateTime;

    use super::*;
    use crate::resolver::columns::{ResolvedTable, TableScope};
    use crate::types::{CollectionInfo, EngineType};

    fn column(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn table_scope() -> TableScope {
        let info = CollectionInfo {
            name: "t".into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                column("id", SqlDataType::Int64, true),
                column("n", SqlDataType::Int64, false),
                column("name", SqlDataType::String, false),
                column("at", SqlDataType::Timestamp, false),
                column("flag", SqlDataType::Bool, false),
                column("price", SqlDataType::Decimal(None), false),
                column("cost", SqlDataType::Decimal(None), false),
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: None,
            info,
        })
        .expect("single-relation scope")
    }

    fn col(name: &str) -> Box<SqlExpr> {
        Box::new(SqlExpr::Column {
            table: None,
            name: name.into(),
        })
    }

    fn lit(value: SqlValue) -> Box<SqlExpr> {
        Box::new(SqlExpr::Literal(value))
    }

    fn cmp(left: Box<SqlExpr>, op: BinaryOp, right: Box<SqlExpr>) -> SqlExpr {
        SqlExpr::BinaryOp { left, op, right }
    }

    fn typed(mut expr: SqlExpr) -> Result<SqlExpr> {
        let tables = table_scope();
        type_comparisons(&mut expr, &ColumnScope::Relations(&tables))?;
        Ok(expr)
    }

    fn right_literal(expr: &SqlExpr) -> &SqlValue {
        match expr {
            SqlExpr::BinaryOp { right, .. } => match right.as_ref() {
                SqlExpr::Literal(v) => v,
                other => panic!("expected a literal, got {other:?}"),
            },
            other => panic!("expected a comparison, got {other:?}"),
        }
    }

    /// An untyped literal against an integer column reads as an integer.
    #[test]
    fn untyped_text_reads_as_the_column_type() {
        let expr = typed(cmp(
            col("n"),
            BinaryOp::Eq,
            lit(SqlValue::String("5".into())),
        ))
        .expect("types");
        assert_eq!(right_literal(&expr), &SqlValue::Int(5));
        let expr = typed(cmp(
            col("flag"),
            BinaryOp::Eq,
            lit(SqlValue::String("t".into())),
        ))
        .expect("types");
        assert_eq!(right_literal(&expr), &SqlValue::Bool(true));
        let expr = typed(cmp(
            col("name"),
            BinaryOp::Gt,
            lit(SqlValue::String("10".into())),
        ))
        .expect("types");
        assert_eq!(right_literal(&expr), &SqlValue::String("10".into()));
    }

    /// Text that spells no value of the column type is `22P02`, or `22007`
    /// for an instant.
    #[test]
    fn unreadable_text_is_an_input_syntax_error() {
        let err = typed(cmp(
            col("n"),
            BinaryOp::Gt,
            lit(SqlValue::String("abc".into())),
        ))
        .expect_err("abc is no integer");
        assert!(
            matches!(&err, SqlError::InvalidTextRepresentation { type_name, text }
                if *type_name == "bigint" && text == "abc"),
            "{err:?}"
        );
        let err = typed(cmp(
            col("at"),
            BinaryOp::Gt,
            lit(SqlValue::String("abc".into())),
        ))
        .expect_err("abc is no instant");
        assert!(
            matches!(err, SqlError::InvalidDatetimeFormat { .. }),
            "{err:?}"
        );
    }

    /// Two typed operands of different families are `42883`.
    #[test]
    fn typed_operands_of_different_families_are_an_undefined_operator() {
        let err = typed(cmp(col("n"), BinaryOp::Eq, lit(SqlValue::Bool(true))))
            .expect_err("no integer = boolean");
        assert_eq!(
            err,
            SqlError::UndefinedOperator {
                op: "=",
                left: "bigint",
                right: "boolean",
            }
        );
        assert_eq!(err.to_string(), "operator does not exist: bigint = boolean");
        let err = typed(cmp(col("name"), BinaryOp::Gt, lit(SqlValue::Int(5))))
            .expect_err("no text > integer");
        assert_eq!(err.to_string(), "operator does not exist: text > integer");
        let err = typed(cmp(
            lit(SqlValue::Bool(true)),
            BinaryOp::Gt,
            lit(SqlValue::Int(1)),
        ))
        .expect_err("no boolean > integer");
        assert_eq!(
            err.to_string(),
            "operator does not exist: boolean > integer"
        );
    }

    /// A numeric literal against an instant column is epoch milliseconds.
    #[test]
    fn a_number_against_an_instant_is_epoch_milliseconds() {
        let expr = typed(cmp(
            col("at"),
            BinaryOp::Ge,
            lit(SqlValue::Int(1_583_402_400_000)),
        ))
        .expect("types");
        assert!(matches!(right_literal(&expr), SqlValue::Timestamp(at)
            if at.micros == 1_583_402_400_000_000));
    }

    /// A numeric primary key coerces an untyped numeric literal like any
    /// other numeric column, and rejects invalid text with `22P02`.
    #[test]
    fn a_primary_key_coerces_its_literal() {
        let expr = typed(cmp(
            col("id"),
            BinaryOp::Eq,
            lit(SqlValue::String("5".into())),
        ))
        .expect("types");
        assert_eq!(right_literal(&expr), &SqlValue::Int(5));
        assert!(matches!(
            typed(cmp(
                col("id"),
                BinaryOp::Eq,
                lit(SqlValue::String("x".into()))
            )),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));
    }

    /// A decimal primary key coerces an untyped numeric literal to `Decimal`
    /// so canonical numeric key lookup matches `'1.00'` with `1`.
    #[test]
    fn a_decimal_primary_key_coerces_untyped_numeric_literals() {
        let pk = column("k", SqlDataType::Decimal(None), true);
        assert_eq!(
            coerce_column_literal(&pk, "=", SqlValue::String("1.00".into()))
                .expect("numeric string coerces"),
            SqlValue::Decimal("1.00".parse().expect("decimal"))
        );
        assert!(coerce_column_literal(&pk, "=", SqlValue::String("nope".into())).is_err());

        let uuid_pk = column("u", SqlDataType::Uuid, true);
        assert_eq!(
            coerce_column_literal(
                &uuid_pk,
                "=",
                SqlValue::String("550E8400-E29B-41D4-A716-446655440000".into()),
            )
            .expect("uuid pk coerces"),
            SqlValue::Uuid("550e8400-e29b-41d4-a716-446655440000".into())
        );

        let bytes_pk = column("b", SqlDataType::Bytes, true);
        assert_eq!(
            coerce_column_literal(&bytes_pk, "=", SqlValue::String("\\x0A0B".into()))
                .expect("bytea pk coerces"),
            SqlValue::Bytes(vec![0x0a, 0x0b])
        );

        let dur_pk = column("d", SqlDataType::Duration, true);
        assert_eq!(
            coerce_column_literal(&dur_pk, "=", SqlValue::String("01:00:00".into()))
                .expect("duration pk coerces"),
            SqlValue::Duration(nodedb_types::NdbDuration::from_hours(1).unwrap())
        );
    }

    /// An operand with no plan-time type defers the pair to run time.
    #[test]
    fn an_unknown_operand_defers_to_run_time() {
        let undeclared = cmp(
            col("free"),
            BinaryOp::Gt,
            lit(SqlValue::String("abc".into())),
        );
        let expr = typed(undeclared).expect("defers");
        assert_eq!(right_literal(&expr), &SqlValue::String("abc".into()));
        assert!(typed(cmp(col("free"), BinaryOp::Eq, lit(SqlValue::Bool(true)))).is_ok());
        assert!(typed(cmp(col("n"), BinaryOp::Eq, lit(SqlValue::Null))).is_ok());
    }

    /// `IN`, `BETWEEN`, a simple `CASE` and nested predicates are typed.
    #[test]
    fn membership_ranges_and_case_are_typed() {
        let in_list = SqlExpr::InList {
            expr: col("n"),
            list: vec![SqlExpr::Literal(SqlValue::String("1".into()))],
            negated: false,
        };
        let SqlExpr::InList { list, .. } = typed(in_list).expect("types") else {
            panic!("expected IN");
        };
        assert!(matches!(list[0], SqlExpr::Literal(SqlValue::Int(1))));
        let between = SqlExpr::Between {
            expr: col("n"),
            low: lit(SqlValue::String("1".into())),
            high: lit(SqlValue::String("x".into())),
            negated: false,
        };
        assert!(matches!(
            typed(between),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));
        let case = SqlExpr::Case {
            operand: Some(col("flag")),
            when_then: vec![(
                SqlExpr::Literal(SqlValue::Int(1)),
                SqlExpr::Literal(SqlValue::Int(1)),
            )],
            else_expr: None,
        };
        assert!(matches!(
            typed(case),
            Err(SqlError::UndefinedOperator { .. })
        ));
        let nested = SqlExpr::UnaryOp {
            op: crate::types::UnaryOp::Not,
            expr: Box::new(cmp(col("n"), BinaryOp::Lt, lit(SqlValue::Bool(false)))),
        };
        assert!(typed(nested).is_err());
    }

    /// Two numeric columns compare as they are: no cast wraps either.
    #[test]
    fn numeric_columns_compare_uncast() {
        for op in [
            BinaryOp::Eq,
            BinaryOp::Ne,
            BinaryOp::IsDistinctFrom,
            BinaryOp::Gt,
        ] {
            let expr = typed(cmp(col("price"), op, col("cost"))).expect("types");
            assert!(
                matches!(expr, SqlExpr::BinaryOp { ref left, ref right, .. }
                    if matches!(**left, SqlExpr::Column { .. })
                        && matches!(**right, SqlExpr::Column { .. })),
                "{op:?}"
            );
        }
    }

    /// The column-literal rule a policy literal reads through.
    #[test]
    fn a_policy_literal_reads_by_the_column_rule() {
        let at = column("at", SqlDataType::Timestamp, false);
        assert!(matches!(
            coerce_column_literal(&at, ">=", SqlValue::String("2020-03-05".into())),
            Ok(SqlValue::Timestamp(_))
        ));
        assert!(matches!(
            coerce_column_literal(&at, ">=", SqlValue::Bool(true)),
            Err(SqlError::UndefinedOperator { .. })
        ));
        let id = column("id", SqlDataType::String, true);
        assert!(matches!(
            coerce_column_literal(&id, "=", SqlValue::Int(5)),
            Err(SqlError::UndefinedOperator {
                op: "=",
                left: "text",
                right: "integer",
            })
        ));
        let pk_at = column("pk_at", SqlDataType::Timestamp, true);
        let early = SqlValue::Timestamp(NdbDateTime::from_micros(1_583_402_400_000_000));
        assert_eq!(
            coerce_column_literal(&pk_at, "=", SqlValue::Int(1_583_402_400_000)),
            Ok(early.clone())
        );
        assert_eq!(
            coerce_column_literal(&pk_at, "=", SqlValue::String("2020-03-05 10:00:00".into())),
            Ok(early)
        );
    }

    /// An instant-typed primary key coerces on every comparison operator just
    /// like a non-key instant column.
    #[test]
    fn an_instant_primary_key_coerces_on_comparisons() {
        let mut tables = table_scope();
        let pk_at = column("pk_at", SqlDataType::Timestamp, true);
        let early_dt = NdbDateTime::from_micros(1_583_402_400_000_000);
        let info = CollectionInfo {
            name: "tk".into(),
            engine: EngineType::DocumentStrict,
            columns: vec![pk_at],
            primary_key: Some("pk_at".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        };
        tables
            .add(ResolvedTable {
                name: info.name.clone(),
                alias: None,
                info,
            })
            .expect("add instant-key table");
        let scope = ColumnScope::Relations(&tables);
        for op in [BinaryOp::Eq, BinaryOp::Gt, BinaryOp::Le] {
            let mut expr = cmp(col("pk_at"), op, lit(SqlValue::Int(1_583_402_400_000)));
            type_comparisons(&mut expr, &scope).expect("numeric epoch coerces");
            assert_eq!(right_literal(&expr), &SqlValue::Timestamp(early_dt));

            let mut text_expr = cmp(
                col("pk_at"),
                op,
                lit(SqlValue::String("2020-03-05 10:00:00".into())),
            );
            type_comparisons(&mut text_expr, &scope).expect("text instant coerces");
            assert_eq!(right_literal(&text_expr), &SqlValue::Timestamp(early_dt));
        }
    }

    #[test]
    fn quantified_compare_parses_text_arrays_and_coerces_elements() {
        let expr = SqlExpr::QuantifiedCompare {
            left: col("n"),
            op: BinaryOp::Eq,
            all: false,
            right: lit(SqlValue::String("{10,NULL,30}".into())),
        };
        let resolved = typed(expr).expect("text array resolves");
        let SqlExpr::QuantifiedCompare { right, .. } = resolved else {
            panic!("expected QuantifiedCompare");
        };
        assert!(matches!(
            *right,
            SqlExpr::ArrayLiteral(ref elems)
                if matches!(elems.as_slice(), [
                    SqlExpr::Literal(SqlValue::Int(10)),
                    SqlExpr::Literal(SqlValue::Null),
                    SqlExpr::Literal(SqlValue::Int(30))
                ])
        ));

        let bad_syntax = SqlExpr::QuantifiedCompare {
            left: col("n"),
            op: BinaryOp::Eq,
            all: false,
            right: lit(SqlValue::String("not-an-array".into())),
        };
        assert!(matches!(
            typed(bad_syntax),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));

        let non_array = SqlExpr::QuantifiedCompare {
            left: col("n"),
            op: BinaryOp::Eq,
            all: false,
            right: lit(SqlValue::Int(5)),
        };
        assert!(matches!(
            typed(non_array),
            Err(SqlError::DatatypeMismatch { .. })
        ));
    }

    #[test]
    fn greatest_least_coalesce_nullif_and_case_coerce_text_literal_to_timestamp() {
        let jan1 = NdbDateTime::from_micros(1_704_067_200_000_000);
        let is_jan1 =
            |e: &SqlExpr| matches!(e, SqlExpr::Literal(v) if *v == SqlValue::Timestamp(jan1));
        for name in ["greatest", "least", "coalesce", "nullif"] {
            let expr = SqlExpr::Function {
                name: name.into(),
                args: vec![*col("at"), *lit(SqlValue::String("2024-01-01".into()))],
                distinct: false,
            };
            let resolved = typed(expr).unwrap_or_else(|e| panic!("{name}: {e:?}"));
            let SqlExpr::Function { args, .. } = resolved else {
                panic!("expected Function");
            };
            assert!(
                is_jan1(&args[1]),
                "{name}(at, '2024-01-01') must coerce literal to Timestamp, got {:?}",
                args[1]
            );

            let reversed = SqlExpr::Function {
                name: name.into(),
                args: vec![*lit(SqlValue::String("2024-01-01".into())), *col("at")],
                distinct: false,
            };
            let resolved_rev = typed(reversed).unwrap_or_else(|e| panic!("{name} rev: {e:?}"));
            let SqlExpr::Function { args, .. } = resolved_rev else {
                panic!("expected Function");
            };
            assert!(
                is_jan1(&args[0]),
                "{name}('2024-01-01', at) must coerce literal to Timestamp, got {:?}",
                args[0]
            );

            let bad = SqlExpr::Function {
                name: name.into(),
                args: vec![*col("at"), *lit(SqlValue::String("not-a-timestamp".into()))],
                distinct: false,
            };
            assert!(
                matches!(typed(bad), Err(SqlError::InvalidDatetimeFormat { .. })),
                "{name}(at, 'not-a-timestamp') must fail with InvalidDatetimeFormat"
            );
        }

        // CASE with TIMESTAMP THEN and text literal ELSE (and reversed).
        let case_else = SqlExpr::Case {
            operand: None,
            when_then: vec![(*col("flag"), *col("at"))],
            else_expr: Some(lit(SqlValue::String("2024-01-01".into()))),
        };
        let SqlExpr::Case { else_expr, .. } = typed(case_else).expect("case coerces else") else {
            panic!("expected Case");
        };
        assert!(
            else_expr.as_deref().is_some_and(is_jan1),
            "CASE else must coerce to Timestamp, got {else_expr:?}"
        );

        let case_then = SqlExpr::Case {
            operand: None,
            when_then: vec![(*col("flag"), *lit(SqlValue::String("2024-01-01".into())))],
            else_expr: Some(col("at")),
        };
        let SqlExpr::Case { when_then, .. } = typed(case_then).expect("case coerces then") else {
            panic!("expected Case");
        };
        assert!(
            is_jan1(&when_then[0].1),
            "CASE then must coerce to Timestamp, got {:?}",
            when_then[0].1
        );

        // Nested greatest(coalesce(at, '2024-01-01'), '2024-01-01') propagates TIMESTAMP.
        let nested = SqlExpr::Function {
            name: "greatest".into(),
            args: vec![
                SqlExpr::Function {
                    name: "coalesce".into(),
                    args: vec![*col("at"), *lit(SqlValue::String("2024-01-01".into()))],
                    distinct: false,
                },
                *lit(SqlValue::String("2024-01-01".into())),
            ],
            distinct: false,
        };
        let SqlExpr::Function { args, .. } = typed(nested).expect("nested coerces") else {
            panic!("expected Function");
        };
        assert!(
            is_jan1(&args[1]),
            "nested greatest must coerce to Timestamp, got {:?}",
            args[1]
        );
    }
}
