// SPDX-License-Identifier: Apache-2.0

//! The WHERE of a SELECT is boolean, as in PostgreSQL.
//!
//! A WHERE that reads no column and holds no subquery folds at plan time.
//! A folded value that is neither a boolean nor NULL is SQLSTATE `42804`.
//! A bare string literal is an untyped constant, so it reads as a boolean:
//! `WHERE 't'` is true, and `WHERE 'x'` is SQLSTATE `22P02`.

use std::borrow::Cow;
use std::ops::ControlFlow;

use sqlparser::ast::{self, Select, Visit, Visitor};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::const_fold::{FoldScope, fold_constant_scoped};
use crate::resolver::ColumnScope;
use crate::types::{SqlCatalog, SqlExpr, SqlValue};

/// `select` with its WHERE typed as a boolean.
///
/// A bare string literal WHERE becomes the boolean it spells. Any other
/// constant WHERE that folds to a value of another type is refused.
pub(in crate::planner::select) fn typed_where<'a>(
    select: &'a Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
) -> Result<Cow<'a, Select>> {
    let Some(selection) = &select.selection else {
        return Ok(Cow::Borrowed(select));
    };
    if let ast::Expr::Value(value) = selection
        && let ast::Value::SingleQuotedString(text) = &value.value
    {
        let spelled = fold(&untyped_boolean(text), catalog, functions)?;
        let keeps = match spelled {
            Some(SqlValue::Bool(keeps)) => keeps,
            Some(_) | None => {
                return Err(SqlError::InvalidTextRepresentation {
                    type_name: "boolean",
                    text: text.clone(),
                });
            }
        };
        let mut typed = select.clone();
        typed.selection = Some(ast::Expr::Value(ast::Value::Boolean(keeps).into()));
        return Ok(Cow::Owned(typed));
    }
    if reads_rows(selection) {
        return Ok(Cow::Borrowed(select));
    }
    let predicate = crate::resolver::expr::convert_expr(selection, &ColumnScope::Unchecked)?;
    match fold(&predicate, catalog, functions)? {
        Some(SqlValue::Bool(_) | SqlValue::Null) | None => Ok(Cow::Borrowed(select)),
        Some(other) => Err(non_boolean_where(&predicate, &other)),
    }
}

/// The `42804` error of a WHERE whose value `value` of expression
/// `predicate` is no boolean.
pub(in crate::planner::select) fn non_boolean_where(
    predicate: &SqlExpr,
    value: &SqlValue,
) -> SqlError {
    SqlError::DatatypeMismatch {
        detail: format!(
            "argument of WHERE must be type boolean, not type {}",
            type_name(predicate, value)
        ),
    }
}

/// The PostgreSQL type name of `value`. An integer takes the width
/// `predicate` has, so `2` is `integer` and `2::INT8` is `bigint`.
fn type_name(predicate: &SqlExpr, value: &SqlValue) -> &'static str {
    match value {
        SqlValue::Int(_) => crate::resolver::expr::int_width_of(predicate, &ColumnScope::Unchecked)
            .map_or("bigint", |width| width.type_name()),
        SqlValue::Float(_) => "double precision",
        SqlValue::Decimal(_) => "numeric",
        SqlValue::Bool(_) => "boolean",
        SqlValue::String(_) => "text",
        SqlValue::Bytes(_) => "bytea",
        SqlValue::Uuid(_) => "uuid",
        SqlValue::Array(_) => "array",
        SqlValue::Object(_) => "json",
        SqlValue::Timestamp(_) => "timestamp without time zone",
        SqlValue::Timestamptz(_) => "timestamp with time zone",
        SqlValue::Geometry(_) => "geometry",
        SqlValue::Duration(_) => "interval",
        SqlValue::Null => "unknown",
    }
}

/// `CAST(text AS BOOLEAN)`, the boolean an untyped string literal spells.
fn untyped_boolean(text: &str) -> SqlExpr {
    SqlExpr::Cast {
        expr: Box::new(SqlExpr::Literal(SqlValue::String(text.to_string()))),
        to_type: "BOOLEAN".into(),
    }
}

/// `expr` folded for this execution. `None` when the folder cannot reduce it.
fn fold(
    expr: &SqlExpr,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
) -> Result<Option<SqlValue>> {
    fold_constant_scoped(expr, functions, FoldScope::Once, &catalog.crs_context())
}

/// Whether `expr` reads a column or holds a subquery, so its value depends
/// on the rows.
fn reads_rows(expr: &ast::Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
            match expr {
                ast::Expr::Identifier(_)
                | ast::Expr::CompoundIdentifier(_)
                | ast::Expr::Subquery(_)
                | ast::Expr::Exists { .. }
                | ast::Expr::InSubquery { .. } => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    expr.visit(&mut Finder).is_break()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;

    struct NoCatalog;

    impl SqlCatalog for NoCatalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            _: &str,
        ) -> std::result::Result<Option<crate::types::CollectionInfo>, crate::types::SqlCatalogError>
        {
            Ok(None)
        }
    }

    fn typed(sql: &str) -> Result<Option<ast::Expr>> {
        let statements = parse_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let Some(ast::Statement::Query(query)) = statements.first() else {
            panic!("{sql}: expected a query");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}: expected a SELECT body");
        };
        Ok(typed_where(select, &NoCatalog, &FunctionRegistry::new())?
            .selection
            .clone())
    }

    #[test]
    fn a_non_boolean_constant_where_is_a_datatype_mismatch() {
        for (sql, type_name) in [
            ("SELECT 1 WHERE 2", "integer"),
            ("SELECT * FROM t WHERE 2", "integer"),
            ("SELECT * FROM t WHERE 1 + 1", "integer"),
            ("SELECT 1 WHERE 'a' || 'b'", "text"),
        ] {
            match typed(sql) {
                Err(SqlError::DatatypeMismatch { detail }) => assert_eq!(
                    detail,
                    format!("argument of WHERE must be type boolean, not type {type_name}"),
                    "{sql}"
                ),
                other => panic!("{sql}: expected 42804, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_boolean_null_or_row_reading_where_stays() {
        for sql in [
            "SELECT 1 WHERE 1 = 1",
            "SELECT 1 WHERE NULL",
            "SELECT * FROM t WHERE x",
            "SELECT 1 WHERE EXISTS (SELECT 2 FROM t)",
        ] {
            assert!(typed(sql).is_ok(), "{sql}");
        }
    }

    #[test]
    fn an_untyped_string_where_reads_as_a_boolean() {
        let truth = |sql: &str| match typed(sql) {
            Ok(Some(ast::Expr::Value(value))) => value.value,
            other => panic!("{sql}: expected a boolean literal, got {other:?}"),
        };
        assert_eq!(truth("SELECT 1 WHERE 't'"), ast::Value::Boolean(true));
        assert_eq!(truth("SELECT 1 WHERE 'false'"), ast::Value::Boolean(false));
        assert!(matches!(
            typed("SELECT 1 WHERE 'maybe'"),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));
    }
}
