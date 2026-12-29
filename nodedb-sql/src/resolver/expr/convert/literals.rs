// SPDX-License-Identifier: Apache-2.0

//! Literal, cast, array, and interval conversion.

use nodedb_types::pg_array_text::{PgArrayItem, parse_pg_array};
use sqlparser::ast::{
    Array, ArrayElemTypeDef, DataType, Expr, Interval, TypedString, Value, ValueWithSpan,
};

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::resolver::expr::value::{convert_value, parse_interval_to_micros};
use crate::types::*;

use super::entry::convert_expr_depth;
use super::typed_literal::TypedKind;

pub(super) fn convert_value_expr(val: &ValueWithSpan) -> Result<SqlExpr> {
    Ok(SqlExpr::Literal(convert_value(&val.value)?))
}

/// `TYPE '...'`. A timestamp, UUID, bytea or decimal type resolves to its
/// typed value, refusing text that spells none. Any other type keeps the
/// text.
pub(super) fn convert_typed_string(ts: &TypedString) -> Result<SqlExpr> {
    let raw = match &ts.value.value {
        Value::SingleQuotedString(s) => s.clone(),
        other => {
            return Err(SqlError::Unsupported {
                detail: format!("typed string value: {other}"),
            });
        }
    };
    match TypedKind::of(&ts.data_type)? {
        Some(kind) => Ok(SqlExpr::Literal(kind.parse_text(&raw)?)),
        None => {
            // `TEXT 'x'` is typed text, not an untyped literal: it keeps
            // its cast, so a comparison types it as `text`.
            let type_name = format!("{}", ts.data_type);
            let text_typed = matches!(
                nodedb_query::CastType::from_type_name(&type_name),
                Some(nodedb_query::CastType::String)
            ) || type_name.eq_ignore_ascii_case("bpchar");
            let literal = SqlExpr::Literal(SqlValue::String(raw));
            Ok(if text_typed {
                SqlExpr::Cast {
                    expr: Box::new(literal),
                    to_type: type_name,
                }
            } else {
                literal
            })
        }
    }
}

pub(super) fn convert_cast(
    expr: &Expr,
    data_type: &DataType,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    // `::tsvector`, `::tsquery`, and `::regconfig` casts are PG surface notation;
    // the inner expression is the actual text value. Elide the cast and
    // return the inner expression directly — no runtime type change is
    // needed since we operate on plain strings internally.
    let type_str = format!("{data_type}").to_ascii_lowercase();
    if matches!(
        type_str.as_str(),
        "tsvector"
            | "pg_catalog.tsvector"
            | "tsquery"
            | "pg_catalog.tsquery"
            | "regconfig"
            | "pg_catalog.regconfig"
    ) {
        return convert_expr_depth(expr, depth, scope);
    }
    let inner = convert_expr_depth(expr, depth, scope)?;
    if let DataType::Array(elem_def) = data_type
        && let Some(casted) = try_convert_array_cast(&inner, elem_def)?
    {
        return Ok(casted);
    }
    // Resolved for every cast, so a `DECIMAL(p,s)` typmod that is not valid
    // is refused here, never at run time.
    let kind = TypedKind::of(data_type)?;
    // A literal cast to a timestamp, UUID, bytea or decimal type resolves to
    // the typed value here, so `'...'::uuid` stores a UUID, never its text,
    // and `12.50::decimal` the exact decimal, never a float.
    if let SqlExpr::Literal(value) = &inner
        && let Some(kind) = kind
        && let Some(typed) = kind.cast(value.clone())?
    {
        return Ok(SqlExpr::Literal(typed));
    }
    Ok(SqlExpr::Cast {
        expr: Box::new(inner),
        to_type: format!("{data_type}"),
    })
}

fn try_convert_array_cast(inner: &SqlExpr, elem_def: &ArrayElemTypeDef) -> Result<Option<SqlExpr>> {
    let elem_dt = match elem_def {
        ArrayElemTypeDef::AngleBracket(dt)
        | ArrayElemTypeDef::SquareBracket(dt, _)
        | ArrayElemTypeDef::Parenthesis(dt)
        | ArrayElemTypeDef::Qualified(dt, _) => Some(dt.as_ref()),
        ArrayElemTypeDef::None => None,
    };
    match inner {
        SqlExpr::Literal(SqlValue::Null) => Ok(Some(SqlExpr::Literal(SqlValue::Null))),
        SqlExpr::Literal(SqlValue::String(text)) => {
            let items = parse_pg_array(text).map_err(|_| SqlError::InvalidTextRepresentation {
                type_name: "anyarray",
                text: text.clone(),
            })?;
            Ok(Some(pg_array_items_to_expr(items, elem_dt)?))
        }
        SqlExpr::ArrayLiteral(elems) => Ok(Some(cast_array_literal_elems(elems, elem_dt)?)),
        _ => Ok(None),
    }
}

fn pg_array_items_to_expr(items: Vec<PgArrayItem>, elem_dt: Option<&DataType>) -> Result<SqlExpr> {
    let converted = items
        .into_iter()
        .map(|item| match item {
            PgArrayItem::Null => Ok(SqlExpr::Literal(SqlValue::Null)),
            PgArrayItem::Text(s) => {
                cast_array_scalar(SqlExpr::Literal(SqlValue::String(s)), elem_dt)
            }
            PgArrayItem::Array(sub) => pg_array_items_to_expr(sub, elem_dt),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(SqlExpr::ArrayLiteral(converted))
}

fn cast_array_literal_elems(elems: &[SqlExpr], elem_dt: Option<&DataType>) -> Result<SqlExpr> {
    let converted = elems
        .iter()
        .map(|elem| match elem {
            SqlExpr::ArrayLiteral(sub) => cast_array_literal_elems(sub, elem_dt),
            SqlExpr::Literal(SqlValue::Null) => Ok(SqlExpr::Literal(SqlValue::Null)),
            other => cast_array_scalar(other.clone(), elem_dt),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(SqlExpr::ArrayLiteral(converted))
}

fn cast_array_scalar(elem: SqlExpr, elem_dt: Option<&DataType>) -> Result<SqlExpr> {
    let Some(dt) = elem_dt else {
        return Ok(elem);
    };
    let kind = TypedKind::of(dt)?;
    if let SqlExpr::Literal(value) = &elem
        && let Some(kind) = kind
        && let Some(typed) = kind.cast(value.clone())?
    {
        return Ok(SqlExpr::Literal(typed));
    }
    Ok(SqlExpr::Cast {
        expr: Box::new(elem),
        to_type: format!("{dt}"),
    })
}

pub(super) fn convert_array(
    array: &Array,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    let elems = array
        .elem
        .iter()
        .map(|e| convert_expr_depth(e, depth, scope))
        .collect::<Result<_>>()?;
    Ok(SqlExpr::ArrayLiteral(elems))
}

pub(super) fn convert_wildcard() -> Result<SqlExpr> {
    Ok(SqlExpr::Wildcard)
}

pub(super) fn convert_interval(interval: &Interval) -> Result<SqlExpr> {
    // INTERVAL '1 hour' → microseconds as i64 literal.
    // The interval value is typically a string literal.
    let interval_str = match interval.value.as_ref() {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => s.clone(),
            Value::Number(n, _) => {
                // INTERVAL 5 HOUR → combine number with leading_field.
                if let Some(ref field) = interval.leading_field {
                    format!("{n} {field}")
                } else {
                    n.clone()
                }
            }
            _ => {
                return Err(SqlError::Unsupported {
                    detail: format!("INTERVAL value: {}", interval.value),
                });
            }
        },
        _ => {
            return Err(SqlError::Unsupported {
                detail: format!("INTERVAL expression: {}", interval.value),
            });
        }
    };

    // If leading_field is specified, append it: INTERVAL '5' HOUR → "5 HOUR"
    let full_str = if interval_str.chars().all(|c| c.is_ascii_digit())
        && let Some(ref field) = interval.leading_field
    {
        format!("{interval_str} {field}")
    } else {
        interval_str
    };

    let micros = parse_interval_to_micros(&full_str).ok_or_else(|| SqlError::Parse {
        detail: format!("cannot parse INTERVAL '{full_str}'"),
    })?;

    Ok(SqlExpr::Literal(SqlValue::Duration(
        nodedb_types::NdbDuration::from_micros(micros),
    )))
}

#[cfg(test)]
mod tests {
    use sqlparser::ast::{Expr, Value};

    use crate::error::SqlError;
    use crate::resolver::expr::convert::entry::tests::{first_select_expr, select_expr_lowered};
    use crate::resolver::expr::value::convert_value;
    use crate::types::*;

    /// `'userId'` is a single-quoted string literal.
    #[test]
    fn single_quoted_is_string_literal() {
        let expr = first_select_expr("SELECT 'userId' FROM users");
        match &expr {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) => assert_eq!(s, "userId"),
                other => panic!("expected SingleQuotedString, got {other:?}"),
            },
            other => panic!("expected Value, got {other:?}"),
        }
        // And convert_value maps it to SqlValue::String.
        let Expr::Value(v) = expr else { unreachable!() };
        assert!(matches!(
            convert_value(&v.value),
            Ok(SqlValue::String(s)) if s == "userId"
        ));
    }

    /// `Value::DoubleQuotedString` (non-Postgres dialect) falls through
    /// `convert_value` to `SqlError::Unsupported`. With PostgreSQL dialect
    /// this variant is never produced, but constructing it directly verifies
    /// the arm is absent and not silently accepted.
    #[test]
    fn double_quoted_string_value_unsupported() {
        // Construct the variant directly — it cannot be produced by parsing
        // with PostgreSqlDialect, which is exactly why the arm is dead code.
        let val = Value::DoubleQuotedString("userId".into());
        assert!(
            matches!(convert_value(&val), Err(SqlError::Unsupported { .. })),
            "DoubleQuotedString should be Unsupported, not silently accepted"
        );
    }

    #[test]
    fn interval_literal_is_duration() {
        let expr = select_expr_lowered("SELECT INTERVAL '2 hours' FROM t");
        assert!(
            matches!(
                expr,
                SqlExpr::Literal(SqlValue::Duration(d)) if d.micros == 7_200_000_000
            ),
            "expected Literal(Duration(2h)), got {expr:?}"
        );
    }

    #[test]
    fn tsvector_cast_elided() {
        // 'foo'::tsvector → Literal("foo")
        let expr = select_expr_lowered("SELECT 'foo'::tsvector FROM t");
        assert!(
            matches!(expr, SqlExpr::Literal(SqlValue::String(ref s)) if s == "foo"),
            "expected Literal(\"foo\"), got {expr:?}"
        );
    }

    #[test]
    fn tsquery_cast_elided() {
        // 'rust'::tsquery → Literal("rust")
        let expr = select_expr_lowered("SELECT 'rust'::tsquery FROM t");
        assert!(
            matches!(expr, SqlExpr::Literal(SqlValue::String(ref s)) if s == "rust"),
            "expected Literal(\"rust\"), got {expr:?}"
        );
    }

    #[test]
    fn regconfig_cast_elided() {
        for sql in [
            "SELECT 'english'::regconfig FROM t",
            "SELECT 'english'::pg_catalog.regconfig FROM t",
        ] {
            let expr = select_expr_lowered(sql);
            assert!(
                matches!(expr, SqlExpr::Literal(SqlValue::String(ref s)) if s == "english"),
                "expected Literal(\"english\") for `{sql}`, got {expr:?}"
            );
        }
    }
}
