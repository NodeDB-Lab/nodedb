// SPDX-License-Identifier: Apache-2.0

//! Expressions over the finalized group rows of a GROUP BY result.
//!
//! An ORDER BY or `DISTINCT ON` key after GROUP BY can name an aggregate,
//! projected or not, or compute over one. Those values exist only once the
//! groups are finalized. So each call binds to the column it lands in, and
//! any aggregate the key alone introduces joins the computed list.

use sqlparser::ast;

use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{BindName, bind_aggregate_calls};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::{AggregateExpr, SqlExpr};

use super::aliases::select_output_aliases;

/// Each of `exprs` as an expression over the group rows.
///
/// `aggregates` gains each aggregate a key reads that the SELECT list does
/// not compute. `group_by` holds the GROUP BY keys and `select_items` the
/// raw SELECT list.
pub(in crate::planner::select) fn group_row_exprs<'e>(
    exprs: impl IntoIterator<Item = &'e ast::Expr>,
    aggregates: &mut Vec<AggregateExpr>,
    group_by: &[SqlExpr],
    select_items: &[ast::SelectItem],
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<Vec<SqlExpr>> {
    // A key-only aggregate reads the aggregate's input rows. Over a join
    // those are the merged rows, keyed `qualifier.column`, while the keys
    // read the group rows, keyed by bare column name.
    let input_scope = match scope.column_naming() {
        ColumnNaming::OutputRow => scope.clone().with_column_naming(ColumnNaming::JoinRow),
        ColumnNaming::AsWritten | ColumnNaming::JoinRow | ColumnNaming::JoinWriteRow => {
            scope.clone()
        }
    };
    // Keys read the output after aggregates take their user aliases, so each
    // key addresses the output name. Binding runs to completion first: a
    // key-only aggregate appends to `aggregates`, and the name it lands in
    // has to be in scope when the key converts.
    let bound: Vec<ast::Expr> = exprs
        .into_iter()
        .map(|expr| {
            bind_aggregate_calls(
                expr,
                select_items,
                aggregates,
                functions,
                BindName::Output,
                &input_scope,
            )
        })
        .collect::<Result<Vec<_>>>()?;
    let output_names: Vec<String> = aggregates
        .iter()
        .map(|a| a.alias.clone())
        .chain(select_output_aliases(select_items))
        .collect();
    let row_scope = scope.with_output_names(output_names.iter().cloned());
    // The GROUP BY keys name the aggregate's input fields, so a key is
    // compared with them in that naming.
    let key_scope = input_scope.with_output_names(output_names.iter().cloned());
    bound
        .iter()
        .map(|expr| {
            let converted = convert_expr(expr, &ColumnScope::Relations(&row_scope))?;
            let key_form = convert_expr(expr, &ColumnScope::Relations(&key_scope))?;
            Ok(computed_group_key_ref(converted, &key_form, group_by))
        })
        .collect()
}

/// `expr` as a reference to the group-row column of the computed GROUP BY key
/// it equals, else unchanged.
///
/// A finalized group row carries a computed key (`time_bucket('1 hour', ts)`)
/// under its `group_{index}` row name, and none of the input columns the
/// expression reads. Evaluating the expression over the group row reads
/// NULL, so the key reads the key's column instead. `SqlExpr` has no
/// `PartialEq`, so the match compares the `Debug` rendering. Both sides pass
/// through `convert_expr`, so equal expressions render identically.
///
/// `key_form` is the same key converted in the naming of the aggregate's
/// input rows, the naming the GROUP BY keys carry. Over a join that naming
/// keeps each qualifier, while `expr` names the group row's bare fields.
fn computed_group_key_ref(expr: SqlExpr, key_form: &SqlExpr, group_by: &[SqlExpr]) -> SqlExpr {
    if matches!(key_form, SqlExpr::Column { .. }) {
        return expr;
    }
    let rendered = format!("{key_form:?}");
    match group_by
        .iter()
        .position(|key| format!("{key:?}") == rendered)
    {
        Some(index) => SqlExpr::Column {
            table: None,
            name: crate::planner::agg_naming::computed_group_key_name(index),
        },
        None => expr,
    }
}
