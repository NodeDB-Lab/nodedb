// SPDX-License-Identifier: Apache-2.0

//! Conversion of parsed `VALUES`-clause expressions into planner `SqlValue`s.
//!
//! This is the single surface every DML path (`INSERT`, `UPSERT`, KV entries,
//! `WHERE pk = <literal>` extraction) uses to turn an `ast::Expr` into a
//! concrete value, so constant folding and spatial-constructor handling never
//! drift between them.

use nodedb_crs::CrsContext;
use nodedb_query::functions::SessionEvalContext;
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

pub(crate) type ValuesRows = Vec<Vec<(String, ValuesCell)>>;

pub(crate) fn convert_value_cells_with_session(
    columns: &[String],
    rows: &[ast::Parens<Vec<ast::Expr>>],
    crs: &CrsContext<'_>,
    session: &SessionEvalContext,
    describing: bool,
) -> Result<(ValuesRows, bool)> {
    let mut used_session = false;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut cells = Vec::with_capacity(row.len());
        for (i, expr) in row.iter().enumerate() {
            let col = columns.get(i).cloned().unwrap_or_else(|| format!("col{i}"));
            let (cell, cell_used) =
                expr_to_values_cell_with_session(expr, crs, session, describing)?;
            used_session |= cell_used;
            cells.push((col, cell));
        }
        out.push(cells);
    }
    Ok((out, used_session))
}

pub(crate) fn expr_to_values_cell_with_session(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    session: &SessionEvalContext,
    describing: bool,
) -> Result<(ValuesCell, bool)> {
    if is_default_keyword(expr) {
        return Ok((ValuesCell::Default, false));
    }
    expr_to_sql_value_with_session(expr, crs, session, describing)
        .map(|(v, used)| (ValuesCell::Value(v), used))
}

/// One `VALUES` cell written as text, resolved by the `VALUES` cell rule:
/// a typed literal (`UUID '...'`, `TIMESTAMPTZ '...'`, `BYTEA '...'`) to its
/// typed value, `jsonb_build_object(...)` to a typed object, any other
/// constant expression folded. For a caller that splits `VALUES` text
/// itself, such as a pre-write handler.
pub fn parse_values_cell(text: &str, crs: &CrsContext<'_>) -> Result<SqlValue> {
    parse_values_cell_with_session(text, crs, &SessionEvalContext::default()).map(|(v, _)| v)
}

/// Like [`parse_values_cell`], resolving session scalar functions against
/// `session` and reporting whether any session function was evaluated.
pub fn parse_values_cell_with_session(
    text: &str,
    crs: &CrsContext<'_>,
    session: &SessionEvalContext,
) -> Result<(SqlValue, bool)> {
    let normalized = crate::parser::pg16_literals::normalize_sql_for_parser(text)?;
    let dialect = sqlparser::dialect::PostgreSqlDialect {};
    let mut parser = sqlparser::parser::Parser::new(&dialect)
        .try_with_sql(&normalized)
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
    expr_to_sql_value_with_session(&expr, crs, session, false)
}

#[cfg(test)]
pub(crate) fn expr_to_sql_value(expr: &ast::Expr, crs: &CrsContext<'_>) -> Result<SqlValue> {
    expr_to_sql_value_for(expr, crs, false)
}

#[cfg(test)]
pub(crate) fn expr_to_sql_value_for(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<SqlValue> {
    expr_to_sql_value_with_session(expr, crs, &SessionEvalContext::default(), describing)
        .map(|(v, _)| v)
}

/// Convert a `VALUES` expression into a `SqlValue`. Geo functions resolve
/// SRIDs through `crs`; session functions resolve against `session` and report
/// `used_session = true`. During `Describe` (`describing = true`), geometry
/// constructors and constant expressions fed `NULL` parameter placeholders
/// resolve to `SqlValue::Null` instead of failing schema inference.
pub(crate) fn expr_to_sql_value_with_session(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    session: &SessionEvalContext,
    describing: bool,
) -> Result<(SqlValue, bool)> {
    match expr {
        ast::Expr::Value(v) => convert_value(&v.value).map(|val| (val, false)),
        // Array literals lower element-wise into `SqlValue::Array`; there is
        // no array-literal `SqlValue` the constant folder could produce.
        // Bare fractional literals inside `ARRAY[...]` become `Float` so
        // schemaless collections store numeric arrays (`[0.1,0.2,0.3]`) rather
        // than exact-decimal strings (`["0.1","0.2","0.3"]`), while explicit
        // `::NUMERIC`/`::DECIMAL` casts and top-level scalars keep `Decimal`.
        ast::Expr::Array(ast::Array { elem, .. }) => {
            let mut vals = Vec::with_capacity(elem.len());
            let mut used_session = false;
            for e in elem {
                let (v, used) = array_elem_to_sql_value(e, crs, session, describing)?;
                used_session |= used;
                vals.push(v);
            }
            Ok((SqlValue::Array(vals), used_session))
        }
        // A geometry-producing call resolves through the geometry-expression
        // resolver, which turns a malformed geometry into an error rather
        // than the NULL the generic folder would produce — storing NULL for
        // `ST_GeomFromText('POINT(')` would lose the row's geometry silently.
        ast::Expr::Function(func) => {
            // A typed object, the form a nested object literal rewrites to.
            if let Some(object) =
                super::object_value::object_value_with_session(func, crs, session, describing)
            {
                return object;
            }
            match crate::planner::geometry_expr::fold_geometry_function(func, crs) {
                Some(Ok(val)) => Ok((val, false)),
                Some(Err(_)) if describing && function_args_contain_null(func) => {
                    Ok((SqlValue::Null, false))
                }
                Some(Err(e)) => Err(e),
                // Non-geometry functions (`now()`, `date_add(...)`, registered
                // scalars, session functions) fold through the shared pipeline.
                None => fold_constant_value(expr, crs, session, describing),
            }
        }
        // Everything else — `::TYPE` / `CAST(... AS TYPE)` casts, arithmetic,
        // string concatenation, parenthesised literals — goes through the
        // same resolver and constant folder the `SELECT` projection path
        // uses, so the two surfaces never drift. Only genuinely row- or
        // runtime-dependent expressions (column refs, subqueries, unknown
        // functions) fail here.
        _ => fold_constant_value(expr, crs, session, describing),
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
/// `ARRAY[...]` literals through [`expr_to_sql_value_with_session`] and resolving
/// session functions against `catalog`. Returns `(expr, used_session)`.
pub(crate) fn convert_assignment_value_expr_with_catalog(
    expr: &ast::Expr,
    scope: &crate::resolver::ColumnScope<'_>,
    catalog: &dyn crate::catalog::SqlCatalog,
) -> Result<(SqlExpr, bool)> {
    let crs = catalog.crs_context();
    let session = catalog.session_context();
    let describing = catalog.is_describing();
    if matches!(expr, ast::Expr::Array(_))
        && let Ok((val, used_session)) =
            expr_to_sql_value_with_session(expr, &crs, &session, describing)
    {
        if used_session {
            catalog.mark_session_dependent();
        }
        return Ok((SqlExpr::Literal(val), used_session));
    }
    let mut sql_expr = crate::resolver::expr::convert_expr(expr, scope)?;
    let used_session =
        crate::planner::session_substitute::resolve_session_expr(&mut sql_expr, &session, &crs);
    if used_session {
        catalog.mark_session_dependent();
    }
    Ok((sql_expr, used_session))
}

fn array_elem_to_sql_value(
    expr: &ast::Expr,
    crs: &CrsContext<'_>,
    session: &SessionEvalContext,
    describing: bool,
) -> Result<(SqlValue, bool)> {
    if let Some(f) = bare_fractional_float(expr) {
        return Ok((SqlValue::Float(f), false));
    }
    if let ast::Expr::Array(ast::Array { elem, .. }) = expr {
        let mut vals = Vec::with_capacity(elem.len());
        let mut used_session = false;
        for e in elem {
            let (v, used) = array_elem_to_sql_value(e, crs, session, describing)?;
            used_session |= used;
            vals.push(v);
        }
        return Ok((SqlValue::Array(vals), used_session));
    }
    expr_to_sql_value_with_session(expr, crs, session, describing)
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
    session: &SessionEvalContext,
    describing: bool,
) -> Result<(SqlValue, bool)> {
    let mut sql_expr =
        crate::resolver::expr::convert_expr(expr, &crate::resolver::ColumnScope::Unchecked)?;
    let used_session =
        crate::planner::session_substitute::resolve_session_expr(&mut sql_expr, session, crs);
    let is_volatile = crate::types::plan::expr_is_volatile(&sql_expr);
    if let Some(value) = crate::planner::const_fold::fold_constant_scoped(
        &sql_expr,
        crate::planner::const_fold::default_registry(),
        crate::planner::const_fold::FoldScope::Once,
        crs,
    )? {
        return Ok((value, used_session || is_volatile));
    }
    if describing && expr_uses_null_placeholder(&sql_expr, crs) {
        return Ok((SqlValue::Null, used_session));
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
            // The value is a constant NULL, so a write takes it as one.
            assert_eq!(
                expr_to_sql_value_for(&expr, &crs(), false).expect(sql),
                SqlValue::Null
            );
        }
        assert!(
            expr_to_sql_value_for(&parse("unknown_col + NULL"), &crs(), true).is_err(),
            "column refs stay rejected during Describe"
        );
    }

    #[test]
    fn volatile_functions_fold_with_volatile_flag_and_unknown_or_bare_idents_fail() {
        let session = SessionEvalContext::default();

        let (now_val, now_volatile) =
            parse_values_cell_with_session("now()", &crs(), &session).expect("now()");
        assert!(matches!(now_val, SqlValue::Timestamptz(_)));
        assert!(now_volatile, "now() must mark plan volatile");

        let (ts_val, ts_volatile) =
            parse_values_cell_with_session("CURRENT_TIMESTAMP", &crs(), &session)
                .expect("CURRENT_TIMESTAMP");
        assert!(matches!(ts_val, SqlValue::Timestamptz(_)));
        assert!(ts_volatile, "CURRENT_TIMESTAMP must mark plan volatile");

        let (uuid1, u1_volatile) =
            parse_values_cell_with_session("gen_random_uuid()", &crs(), &session)
                .expect("gen_random_uuid() #1");
        let (uuid2, u2_volatile) =
            parse_values_cell_with_session("gen_random_uuid()", &crs(), &session)
                .expect("gen_random_uuid() #2");
        assert!(
            matches!(&uuid1, SqlValue::Uuid(_))
                || matches!(&uuid1, SqlValue::String(s) if s.len() == 36 && s.contains('-')),
            "expected UUID value, got {uuid1:?}"
        );
        assert!(
            matches!(&uuid2, SqlValue::Uuid(_))
                || matches!(&uuid2, SqlValue::String(s) if s.len() == 36 && s.contains('-')),
            "expected UUID value, got {uuid2:?}"
        );
        assert_ne!(uuid1, uuid2);
        assert!(u1_volatile && u2_volatile);

        assert!(matches!(
            parse_values_cell_with_session("no_such_function(1)", &crs(), &session),
            Err(SqlError::UndefinedFunction { .. })
        ));
        assert!(matches!(
            parse_values_cell_with_session("some_column", &crs(), &session),
            Err(SqlError::Unsupported { .. })
        ));
    }
}
