// SPDX-License-Identifier: Apache-2.0

//! Plan-time guard rejecting `scalar <op> ANY|ALL (subquery)` when the subquery
//! projects an `ARRAY` or `VECTOR` expression so the runtime evaluator never
//! flattens nested arrays.

use nodedb_types::columnar::ColumnType;
use sqlparser::ast::{self, Expr, SetExpr};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::types::{ColumnInfo, SqlCatalog, SqlDataType};

use super::correlate::SubqueryForm;
use super::correlated_side::single_item;

/// Reject `scalar <op> ANY|ALL (subquery)` when `subquery` projects an `ARRAY`
/// or `VECTOR` value and `left` is not itself array/vector typed.
pub(super) fn reject_scalar_over_array_or_vector(
    left: &Expr,
    form: SubqueryForm,
    subquery: &ast::Query,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<()> {
    let rhs_nested = query_projects_array_or_vector(subquery, outer, catalog, functions, temporal);
    if rhs_nested && !is_array_or_vector_expr(left, Some(outer), functions) {
        return Err(SqlError::DatatypeMismatch {
            detail: format!(
                "{} operator cannot compare scalar value with array or vector subquery",
                form.label()
            ),
        });
    }
    Ok(())
}

fn query_projects_array_or_vector(
    query: &ast::Query,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> bool {
    set_expr_projects_array_or_vector(query.body.as_ref(), outer, catalog, functions, temporal)
}

fn set_expr_projects_array_or_vector(
    body: &SetExpr,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> bool {
    match body {
        SetExpr::Select(select) => {
            let Some((expr, _)) = single_item(select) else {
                return false;
            };
            let local_scope = TableScope::resolve_from(catalog, functions, temporal, &select.from)
                .ok()
                .map(|local| local.nested_in(outer.clone()));
            is_array_or_vector_expr(&expr, local_scope.as_ref().or(Some(outer)), functions)
        }
        SetExpr::SetOperation { left, right, .. } => {
            set_expr_projects_array_or_vector(left, outer, catalog, functions, temporal)
                || set_expr_projects_array_or_vector(right, outer, catalog, functions, temporal)
        }
        SetExpr::Query(inner) => {
            query_projects_array_or_vector(inner, outer, catalog, functions, temporal)
        }
        _ => false,
    }
}

fn is_array_or_vector_expr(
    expr: &Expr,
    scope: Option<&TableScope>,
    functions: &FunctionRegistry,
) -> bool {
    match expr {
        Expr::Array(_) => true,
        Expr::Nested(inner) => is_array_or_vector_expr(inner, scope, functions),
        Expr::Cast { data_type, .. } => is_array_or_vector_data_type(data_type),
        Expr::Function(func) => {
            let name = func
                .name
                .0
                .iter()
                .map(|p| match p {
                    ast::ObjectNamePart::Identifier(ident) => normalize_ident(ident),
                    _ => String::new(),
                })
                .collect::<Vec<_>>()
                .join(".");
            functions
                .lookup(&name)
                .and_then(|meta| meta.return_type)
                .is_some_and(|ret| matches!(ret, ColumnType::Array | ColumnType::Vector(_)))
        }
        Expr::Identifier(ident) => scope.is_some_and(|s| {
            let col_name = normalize_ident(ident);
            ColumnScope::Relations(s)
                .declared_column(None, &col_name)
                .is_some_and(column_is_array_or_vector)
        }),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => scope.is_some_and(|s| {
            let table = normalize_ident(&parts[0]);
            let col_name = normalize_ident(&parts[1]);
            ColumnScope::Relations(s)
                .declared_column(Some(&table), &col_name)
                .is_some_and(column_is_array_or_vector)
        }),
        Expr::Case {
            conditions,
            else_result,
            ..
        } => conditions
            .iter()
            .map(|cw| &cw.result)
            .chain(else_result.as_deref())
            .any(|branch| is_array_or_vector_expr(branch, scope, functions)),
        _ => false,
    }
}

fn is_array_or_vector_data_type(dt: &ast::DataType) -> bool {
    if matches!(dt, ast::DataType::Array(_)) {
        return true;
    }
    let rendered = format!("{dt}").trim().to_ascii_uppercase();
    rendered == "ARRAY"
        || rendered.ends_with("[]")
        || rendered == "VECTOR"
        || rendered.starts_with("VECTOR(")
}

fn column_is_array_or_vector(col: &ColumnInfo) -> bool {
    matches!(col.data_type, SqlDataType::Vector(_))
        || col
            .raw_type
            .as_deref()
            .and_then(ColumnType::from_declared_type)
            .is_some_and(|ty| matches!(ty, ColumnType::Array | ColumnType::Vector(_)))
}
