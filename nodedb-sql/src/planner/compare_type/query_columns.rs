// SPDX-License-Identifier: Apache-2.0

//! Type checks between the output columns of two queries, or of one query and
//! an expression.

use sqlparser::ast::{self, Expr, SetExpr};

use crate::TemporalScope;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::types::{SqlCatalog, SqlExpr};

use super::operand_type::{OperandType, PgType, operand_type, paired_column_type};

/// The types of the columns `body` returns, in order. `None` when the plan
/// cannot list them.
fn output_types(
    catalog: &dyn SqlCatalog,
    body: &SetExpr,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Option<Vec<OperandType>> {
    crate::resolver::derived::listed_columns(catalog, body, functions, temporal)
        .map(|columns| columns.iter().map(paired_column_type).collect())
}

/// The two types, when both are known and no operator compares them.
fn unlike(left: OperandType, right: OperandType) -> Option<(PgType, PgType)> {
    match (left, right) {
        (OperandType::Typed(l), OperandType::Typed(r)) if l.class != r.class => Some((l, r)),
        _ => None,
    }
}

/// Refuse `left <op> right` as a set operation when a column pair has no
/// common type.
pub(crate) fn refuse_unlike_branches(
    op: &str,
    left: &SetExpr,
    right: &SetExpr,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<()> {
    let (Some(l), Some(r)) = (
        output_types(catalog, left, functions, temporal),
        output_types(catalog, right, functions, temporal),
    ) else {
        return Ok(());
    };
    match l.into_iter().zip(r).find_map(|(l, r)| unlike(l, r)) {
        Some((l, r)) => Err(SqlError::DatatypeMismatch {
            detail: format!("{op} types {} and {} cannot be matched", l.name, r.name),
        }),
        None => Ok(()),
    }
}

/// Refuse `outer_expr <symbol> (subquery)` when the operand and the
/// subquery's column have no common operator.
pub(crate) fn refuse_unlike_subquery(
    symbol: &'static str,
    outer_expr: &Expr,
    subquery: &ast::Query,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
) -> Result<()> {
    if subquery.with.is_some() {
        return Ok(());
    }
    let scope = ColumnScope::Relations(outer);
    let Ok(operand) = crate::resolver::expr::convert_expr(outer_expr, &scope) else {
        return Ok(());
    };
    let Some(&[column]) = output_types(catalog, &subquery.body, functions, temporal).as_deref()
    else {
        return Ok(());
    };
    let operand = match &operand {
        SqlExpr::Column { table, name } => scope
            .declared_column(table.as_deref(), name)
            .map_or(OperandType::Unknown, paired_column_type),
        other => operand_type(other, &scope),
    };
    match unlike(operand, column) {
        Some((l, r)) => Err(super::resolve::undefined(symbol, l, r)),
        None => Ok(()),
    }
}
