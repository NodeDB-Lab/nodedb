// SPDX-License-Identifier: Apache-2.0

//! Built-in SQL constructs that parse to dedicated AST nodes and lower
//! to ordinary function calls.

use sqlparser::ast::{self, Expr, TrimWhereField};

use crate::error::{Result, SqlError};
use crate::resolver::ColumnScope;
use crate::types::*;

use super::entry::convert_expr_depth;

/// TRIM([BOTH|LEADING|TRAILING] [what FROM] expr) and TRIM(expr, what)
pub(super) fn convert_trim(
    expr: &Expr,
    trim_where: Option<TrimWhereField>,
    trim_what: Option<&Expr>,
    trim_list: Option<&[Expr]>,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    let name = match trim_where {
        Some(TrimWhereField::Leading) => "ltrim",
        Some(TrimWhereField::Trailing) => "rtrim",
        Some(TrimWhereField::Both) | None => "trim",
    };
    let chars = match (trim_what, trim_list) {
        (Some(_), Some(_)) => {
            return Err(SqlError::Unsupported {
                detail: "TRIM with both FROM and a comma character list is not supported".into(),
            });
        }
        (Some(what), None) => Some(what),
        (None, Some([single])) => Some(single),
        (None, Some(_)) => {
            return Err(SqlError::Unsupported {
                detail: "TRIM with multiple trim characters arguments is not supported".into(),
            });
        }
        (None, None) => None,
    };
    let mut args = vec![convert_expr_depth(expr, depth, scope)?];
    if let Some(chars) = chars {
        args.push(convert_expr_depth(chars, depth, scope)?);
    }
    Ok(SqlExpr::Function {
        name: name.into(),
        args,
        distinct: false,
    })
}

/// CEIL(expr)
pub(super) fn convert_ceil(
    expr: &Expr,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    Ok(SqlExpr::Function {
        name: "ceil".into(),
        args: vec![convert_expr_depth(expr, depth, scope)?],
        distinct: false,
    })
}

/// `EXTRACT(field FROM expr)` is `extract('field', expr)`.
pub(super) fn convert_extract(
    field: &ast::DateTimeField,
    expr: &Expr,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    Ok(SqlExpr::Function {
        name: "extract".into(),
        args: vec![
            SqlExpr::Literal(SqlValue::String(field.to_string().to_lowercase())),
            convert_expr_depth(expr, depth, scope)?,
        ],
        distinct: false,
    })
}

/// FLOOR(expr)
pub(super) fn convert_floor(
    expr: &Expr,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    Ok(SqlExpr::Function {
        name: "floor".into(),
        args: vec![convert_expr_depth(expr, depth, scope)?],
        distinct: false,
    })
}

/// SUBSTRING(expr FROM start FOR len)
pub(super) fn convert_substring(
    expr: &Expr,
    substring_from: Option<&Expr>,
    substring_for: Option<&Expr>,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    let mut args = vec![convert_expr_depth(expr, depth, scope)?];
    if let Some(from) = substring_from {
        args.push(convert_expr_depth(from, depth, scope)?);
    } else if substring_for.is_some() {
        // `SUBSTRING(s FOR n)` starts at the first character.
        args.push(SqlExpr::Literal(SqlValue::Int(1)));
    }
    if let Some(len) = substring_for {
        args.push(convert_expr_depth(len, depth, scope)?);
    }
    Ok(SqlExpr::Function {
        name: "substring".into(),
        args,
        distinct: false,
    })
}

#[cfg(test)]
mod tests {
    use super::super::entry::convert_expr;
    use super::super::entry::tests::first_select_expr;
    use crate::error::SqlError;
    use crate::resolver::ColumnScope;
    use crate::types::{SqlExpr, SqlValue};

    #[test]
    fn trim_maps_direction_and_optional_characters() {
        for (sql, expected_fn, expected_chars) in [
            ("SELECT TRIM('  a  ')", "trim", None),
            ("SELECT TRIM(LEADING 'x' FROM 'xxa')", "ltrim", Some("x")),
            ("SELECT TRIM(TRAILING 'x' FROM 'axx')", "rtrim", Some("x")),
            ("SELECT TRIM(BOTH 'x' FROM 'xxaxx')", "trim", Some("x")),
            ("SELECT TRIM('x' FROM 'xxaxx')", "trim", Some("x")),
            ("SELECT TRIM('xyaxy', 'xy')", "trim", Some("xy")),
        ] {
            let ast = first_select_expr(sql);
            let expr = convert_expr(&ast, &ColumnScope::Unchecked).unwrap();
            let SqlExpr::Function { name, args, .. } = expr else {
                panic!("expected Function for {sql}, got {expr:?}");
            };
            assert_eq!(name, expected_fn, "{sql}");
            match expected_chars {
                Some(ch) => {
                    assert_eq!(args.len(), 2, "{sql}");
                    assert!(
                        matches!(&args[1], SqlExpr::Literal(SqlValue::String(s)) if s == ch),
                        "{sql}: {:?}",
                        args[1]
                    );
                }
                None => assert_eq!(args.len(), 1, "{sql}"),
            }
        }

        let err = convert_expr(
            &first_select_expr("SELECT TRIM('xxa', 'x', 'y')"),
            &ColumnScope::Unchecked,
        )
        .unwrap_err();
        assert!(matches!(err, SqlError::Unsupported { .. }), "{err:?}");
    }
}
