// SPDX-License-Identifier: Apache-2.0

//! Conversion of parsed `VALUES`-clause expressions into planner `SqlValue`s.
//!
//! This is the single surface every DML path (`INSERT`, `UPSERT`, KV entries,
//! `WHERE pk = <literal>` extraction) uses to turn an `ast::Expr` into a
//! concrete value, so constant folding and spatial-constructor handling never
//! drift between them.

use nodedb_crs::CrsContext;
use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::resolver::expr::convert_value;
use crate::types::*;

/// One parsed cell of a `VALUES` tuple: either a resolved value expression or
/// the `DEFAULT` keyword.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ValuesCell {
    Value(SqlValue),
    Default,
}

/// Whether `expr` is the unquoted SQL `DEFAULT` keyword.
///
/// `sqlparser` parses an unquoted `default` / `DEFAULT` inside `VALUES (...)`
/// or `SET col = DEFAULT` as `Expr::Identifier` with `quote_style: None`. A
/// double-quoted `"default"` carries `quote_style: Some('"')` and remains an
/// identifier expression.
pub(crate) fn is_default_keyword(expr: &ast::Expr) -> bool {
    matches!(
        expr,
        ast::Expr::Identifier(ident)
            if ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default")
    )
}

pub(crate) fn convert_value_cells(
    columns: &[String],
    rows: &[ast::Parens<Vec<ast::Expr>>],
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<Vec<Vec<(String, ValuesCell)>>> {
    rows.iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(i, expr)| {
                    let col = columns.get(i).cloned().unwrap_or_else(|| format!("col{i}"));
                    let cell = expr_to_values_cell(expr, crs, describing)?;
                    Ok((col, cell))
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect()
}

pub(crate) fn expr_to_values_cell(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<ValuesCell> {
    if is_default_keyword(expr) {
        return Ok(ValuesCell::Default);
    }
    expr_to_sql_value_for(expr, crs, describing).map(ValuesCell::Value)
}

/// One `VALUES` cell written as text, resolved by the `VALUES` cell rule:
/// a typed literal (`UUID '...'`, `TIMESTAMPTZ '...'`, `BYTEA '...'`) to its
/// typed value, `jsonb_build_object(...)` to a typed object, any other
/// constant expression folded. For a caller that splits `VALUES` text
/// itself, such as a pre-write handler.
pub fn parse_values_cell(text: &str, crs: &CrsContext<'_>) -> Result<SqlValue> {
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let mut parser = sqlparser::parser::Parser::new(&dialect)
        .try_with_sql(text)
        .map_err(|e| SqlError::Parse {
            detail: e.to_string(),
        })?;
    let expr = parser.parse_expr().map_err(|e| SqlError::Parse {
        detail: e.to_string(),
    })?;
    if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
        return Err(SqlError::Parse {
            detail: format!("VALUES cell '{text}' has trailing text"),
        });
    }
    expr_to_sql_value(&expr, crs)
}

/// Geo functions resolve SRIDs through `crs`.
pub(crate) fn expr_to_sql_value(expr: &ast::Expr, crs: &CrsContext<'_>) -> Result<SqlValue> {
    expr_to_sql_value_for(expr, crs, false)
}

/// Convert a `VALUES` expression into a `SqlValue`. During `Describe`
/// (`describing = true`), geometry constructors fed `NULL` parameter
/// placeholders resolve to `SqlValue::Null` instead of failing schema inference.
pub(crate) fn expr_to_sql_value_for(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<SqlValue> {
    match expr {
        ast::Expr::Value(v) => convert_value(&v.value),
        // Array literals lower element-wise into `SqlValue::Array`; there is
        // no array-literal `SqlValue` the constant folder could produce.
        // Bare fractional literals inside `ARRAY[...]` become `Float` so
        // schemaless collections store numeric arrays (`[0.1,0.2,0.3]`) rather
        // than exact-decimal strings (`["0.1","0.2","0.3"]`), while explicit
        // `::NUMERIC`/`::DECIMAL` casts and top-level scalars keep `Decimal`.
        ast::Expr::Array(ast::Array { elem, .. }) => {
            let vals = elem
                .iter()
                .map(|e| array_elem_to_sql_value_for(e, crs, describing))
                .collect::<Result<_>>()?;
            Ok(SqlValue::Array(vals))
        }
        // A geometry-producing call resolves through the geometry-expression
        // resolver, which turns a malformed geometry into an error rather
        // than the NULL the generic folder would produce — storing NULL for
        // `ST_GeomFromText('POINT(')` would lose the row's geometry silently.
        ast::Expr::Function(func) => {
            // A typed object, the form a nested object literal rewrites to.
            if let Some(object) = super::object_value::object_value(func, crs, describing) {
                return object;
            }
            match crate::planner::geometry_expr::fold_geometry_function(func, crs) {
                Some(Ok(val)) => Ok(val),
                Some(Err(_)) if describing && function_args_contain_null(func) => {
                    Ok(SqlValue::Null)
                }
                Some(Err(e)) => Err(e),
                // Non-geometry functions (`now()`, `date_add(...)`, registered
                // scalars) fold through the shared pipeline below.
                None => fold_constant_value(expr, crs, describing),
            }
        }
        // Everything else — `::TYPE` / `CAST(... AS TYPE)` casts, arithmetic,
        // string concatenation, parenthesised literals — goes through the
        // same resolver and constant folder the `SELECT` projection path
        // uses, so the two surfaces never drift. Only genuinely row- or
        // runtime-dependent expressions (column refs, subqueries, unknown
        // functions) fail here.
        _ => fold_constant_value(expr, crs, describing),
    }
}

fn function_args_contain_null(func: &ast::Function) -> bool {
    let ast::FunctionArguments::List(list) = &func.args else {
        return false;
    };
    list.args.iter().any(|arg| match arg {
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e))
        | ast::FunctionArg::Named {
            arg: ast::FunctionArgExpr::Expr(e),
            ..
        } => expr_is_or_contains_null(e),
        _ => false,
    })
}

fn expr_is_or_contains_null(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Value(v) => matches!(v.value, ast::Value::Null),
        ast::Expr::Cast { expr, .. } | ast::Expr::Nested(expr) => expr_is_or_contains_null(expr),
        ast::Expr::Function(inner) => function_args_contain_null(inner),
        _ => false,
    }
}

/// Lower an assignment RHS expression (`SET col = <expr>`), folding constant
/// `ARRAY[...]` literals through [`expr_to_sql_value`] so `SET col = ARRAY[0.1, 0.2]`
/// preserves float elements on schemaless updates just like `VALUES`.
pub(crate) fn convert_assignment_value_expr(
    expr: &ast::Expr,
    scope: &crate::resolver::ColumnScope<'_>,
    crs: &CrsContext<'_>,
) -> Result<SqlExpr> {
    if matches!(expr, ast::Expr::Array(_))
        && let Ok(val) = expr_to_sql_value(expr, crs)
    {
        return Ok(SqlExpr::Literal(val));
    }
    crate::resolver::expr::convert_expr(expr, scope)
}

fn array_elem_to_sql_value_for(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<SqlValue> {
    if let Some(f) = bare_fractional_float(expr) {
        return Ok(SqlValue::Float(f));
    }
    if let ast::Expr::Array(ast::Array { elem, .. }) = expr {
        let vals = elem
            .iter()
            .map(|e| array_elem_to_sql_value_for(e, crs, describing))
            .collect::<Result<_>>()?;
        return Ok(SqlValue::Array(vals));
    }
    expr_to_sql_value_for(expr, crs, describing)
}

/// If `expr` is a bare fractional number literal (or unary `+/-` over one),
/// return its `f64` value. Explicit casts (`'0.1'::NUMERIC`, `DECIMAL '0.1'`)
/// and integers return `None`.
fn bare_fractional_float(expr: &ast::Expr) -> Option<f64> {
    match expr {
        ast::Expr::Value(v) => match &v.value {
            ast::Value::Number(n, _) if n.contains('.') && !n.contains('e') && !n.contains('E') => {
                n.parse::<f64>().ok()
            }
            _ => None,
        },
        ast::Expr::UnaryOp { op, expr } => match op {
            ast::UnaryOperator::Minus => bare_fractional_float(expr).map(|f| -f),
            ast::UnaryOperator::Plus => bare_fractional_float(expr),
            _ => None,
        },
        _ => None,
    }
}

fn fold_constant_value(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<SqlValue> {
    let sql_expr =
        crate::resolver::expr::convert_expr(expr, &crate::resolver::ColumnScope::Unchecked)?;
    if let Some(value) = crate::planner::const_fold::fold_constant_default(&sql_expr, crs)? {
        return Ok(value);
    }
    if describing && expr_uses_null_placeholder(&sql_expr, crs) {
        return Ok(SqlValue::Null);
    }
    Err(SqlError::Unsupported {
        detail: format!("value expression: {expr}"),
    })
}

/// True when `expr` did not fold only because an operator, cast, or
/// registered scalar call carried a `NULL` parameter placeholder during
/// `Describe`, never admitting column refs or unknown functions.
fn expr_uses_null_placeholder(expr: &SqlExpr, crs: &CrsContext<'_>) -> bool {
    match expr {
        SqlExpr::Literal(SqlValue::Null) => true,
        SqlExpr::Literal(_) => false,
        SqlExpr::UnaryOp { expr, .. } | SqlExpr::Cast { expr, .. } => {
            expr_uses_null_placeholder(expr, crs)
        }
        SqlExpr::BinaryOp { left, right, .. } => {
            (expr_uses_null_placeholder(left, crs) && is_constant_or_null(right, crs))
                || (is_constant_or_null(left, crs) && expr_uses_null_placeholder(right, crs))
        }
        SqlExpr::ArrayLiteral(items) => {
            items
                .iter()
                .any(|item| expr_uses_null_placeholder(item, crs))
                && items.iter().all(|item| is_constant_or_null(item, crs))
        }
        SqlExpr::Function { .. } => matches!(
            crate::planner::const_fold::fold_constant_default(expr, crs),
            Ok(Some(SqlValue::Null))
        ),
        SqlExpr::Column { .. }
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

fn is_constant_or_null(expr: &SqlExpr, crs: &CrsContext<'_>) -> bool {
    expr_uses_null_placeholder(expr, crs)
        || matches!(
            crate::planner::const_fold::fold_constant_default(expr, crs),
            Ok(Some(_))
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    #[test]
    fn array_fractional_literals_become_floats_while_scalars_and_casts_stay_decimals() {
        assert_eq!(
            parse_values_cell("ARRAY[0.1, -0.2, 3, 0.3]", &crs()).unwrap(),
            SqlValue::Array(vec![
                SqlValue::Float(0.1),
                SqlValue::Float(-0.2),
                SqlValue::Int(3),
                SqlValue::Float(0.3),
            ])
        );
        // Nested arrays also convert bare fractional elements to floats.
        assert_eq!(
            parse_values_cell("ARRAY[ARRAY[0.5, 1.5]]", &crs()).unwrap(),
            SqlValue::Array(vec![SqlValue::Array(vec![
                SqlValue::Float(0.5),
                SqlValue::Float(1.5),
            ])])
        );
        // Explicit NUMERIC/DECIMAL casts inside ARRAY[...] keep Decimal.
        assert_eq!(
            parse_values_cell("ARRAY['0.10'::NUMERIC, NUMERIC '0.20']", &crs()).unwrap(),
            SqlValue::Array(vec![
                SqlValue::Decimal("0.10".parse().unwrap()),
                SqlValue::Decimal("0.20".parse().unwrap()),
            ])
        );
        // Top-level fractional scalar stays Decimal.
        assert_eq!(
            parse_values_cell("12.50", &crs()).unwrap(),
            SqlValue::Decimal("12.50".parse().unwrap())
        );
    }

    #[test]
    fn describing_allows_null_arg_geometry_calls_only() {
        let parse = |sql: &str| {
            let dialect = sqlparser::dialect::PostgreSqlDialect {};
            let mut p = sqlparser::parser::Parser::new(&dialect)
                .try_with_sql(sql)
                .unwrap();
            p.parse_expr().unwrap()
        };

        let null_point = parse("ST_Point(NULL, NULL)");
        assert_eq!(
            expr_to_sql_value_for(&null_point, &crs(), true)
                .expect("Describe allows NULL geometry arg"),
            SqlValue::Null
        );
        assert!(expr_to_sql_value_for(&null_point, &crs(), false).is_err());

        let bad_wkt = parse("ST_GeomFromText('POINT(')");
        assert!(
            expr_to_sql_value_for(&bad_wkt, &crs(), true).is_err(),
            "syntax error without NULL arg still fails during Describe"
        );

        for sql in ["-NULL", "NULL + 1", "upper(NULL) || 'x'"] {
            let expr = parse(sql);
            assert_eq!(
                expr_to_sql_value_for(&expr, &crs(), true).expect(sql),
                SqlValue::Null
            );
            assert!(
                expr_to_sql_value_for(&expr, &crs(), false).is_err(),
                "{sql}"
            );
        }
        assert!(
            expr_to_sql_value_for(&parse("unknown_col + NULL"), &crs(), true).is_err(),
            "column refs stay rejected during Describe"
        );
    }
}
