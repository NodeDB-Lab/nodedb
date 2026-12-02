// SPDX-License-Identifier: Apache-2.0

//! Expressions over the finalized group rows of a GROUP BY result.
//!
//! An ORDER BY or `DISTINCT ON` key after GROUP BY can name an aggregate,
//! projected or not, or compute over one. Those values exist only once the
//! groups are finalized. So each call binds to the column it lands in, and
//! any aggregate the key alone introduces joins the computed list. A
//! sub-expression equal to a computed GROUP BY key reads the key's row
//! column, at any depth.

use sqlparser::ast;

use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{BindName, bind_aggregate_calls};
use crate::planner::group_key_bind::{
    GroupKeyColumns, computed_key_row_names, require_grouped_columns,
};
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
    // The GROUP BY keys name the aggregate's input fields, so a key is
    // compared with them and checked against them in that naming.
    let key_scope = input_scope.with_output_names(output_names.iter().cloned());
    let keys = GroupKeyColumns::new(group_by, &key_scope);
    let check_names: Vec<String> = output_names
        .iter()
        .cloned()
        .chain(computed_key_row_names(group_by))
        .collect();
    let check_scope = input_scope.with_output_names(check_names.iter().cloned());
    // A bound computed key reads its `group_{index}` row column.
    let row_scope = scope.with_output_names(check_names.iter().cloned());
    let mut out = Vec::with_capacity(bound.len());
    for expr in &bound {
        let keyed = keys.bind(expr);
        let checked = convert_expr(&keyed, &ColumnScope::Relations(&check_scope))?;
        require_grouped_columns(&checked, group_by, &check_names, &check_scope)?;
        out.push(convert_expr(&keyed, &ColumnScope::Relations(&row_scope))?);
    }
    Ok(out)
}
