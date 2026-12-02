// SPDX-License-Identifier: Apache-2.0

//! HAVING planning: bind the predicate to computed aggregate columns.
//!
//! A HAVING predicate is evaluated against finalized group rows, so every
//! aggregate it mentions must (a) actually be computed and (b) be addressed by
//! the column name it lands under.
//!
//! Left untranslated, `HAVING SUM(amount) > 0` reaches the executor as a
//! literal `sum(...)` *call* over a group row that has no such column and no
//! scalar `sum` to apply — every group fails the predicate and the query
//! returns nothing, for data that plainly satisfies it. And an aggregate named
//! only in HAVING was never added to the aggregate list, so it was never
//! computed at all.
//!
//! HAVING filters *before* aggregates are renamed to their user aliases, so it
//! binds to the canonical key.
//!
//! A group row carries a computed GROUP BY key (`lower(t)`) under its
//! `group_{index}` row name, and none of the input columns the key reads. So
//! each sub-expression equal to a computed key binds to that row column. A
//! column that is neither a GROUP BY key nor inside an aggregate is SQLSTATE
//! `42803`.

use sqlparser::ast;

use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{BindName, bind_aggregate_calls};
use crate::planner::agg_naming::aggregate_output_key;
use crate::planner::group_key_bind::{
    GroupKeyColumns, computed_key_row_names, require_grouped_columns,
};
use crate::planner::select::select_output_aliases;
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::{AggregateExpr, Filter, SqlExpr};

/// Convert a HAVING clause into filters over finalized group rows.
///
/// `aggregates` is extended in place with any aggregate that appears only in
/// HAVING, so it is computed alongside the projected ones. `group_by` holds
/// the GROUP BY keys, converted in `scope`.
pub fn plan_having(
    having: &ast::Expr,
    projection: &[ast::SelectItem],
    group_by: &[SqlExpr],
    aggregates: &mut Vec<AggregateExpr>,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<Vec<Filter>> {
    let rewritten = bind_aggregate_calls(
        having,
        projection,
        aggregates,
        functions,
        BindName::Canonical,
        scope,
    )?;

    // Any aggregate call still standing is one this rewrite did not reach.
    // Failing loudly beats handing the executor a predicate that silently
    // matches no group.
    if contains_aggregate(&rewritten, functions) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "HAVING predicate shape is not supported: aggregate call in `{having}` could not \
                 be bound to a computed group column"
            ),
        });
    }

    // The rewritten predicate addresses computed group columns: an
    // aggregate's canonical key, its output alias, a computed GROUP BY key's
    // row name, or a SELECT-list alias.
    let output_names: Vec<String> = aggregates
        .iter()
        .map(aggregate_output_key)
        .chain(aggregates.iter().map(|a| a.alias.clone()))
        .chain(computed_key_row_names(group_by))
        .chain(select_output_aliases(projection))
        .collect();
    // The GROUP BY keys carry the naming of `scope`, so the predicate binds
    // to them and is checked against them in that naming.
    let key_scope = scope.with_output_names(output_names.iter().cloned());
    let keyed = GroupKeyColumns::new(group_by, &key_scope).bind(&rewritten);
    let checked = convert_expr(&keyed, &ColumnScope::Relations(&key_scope))?;
    require_grouped_columns(&checked, group_by, &output_names, &key_scope)?;

    // The filter reads the aggregate's output rows. Over a join they key a
    // group column by its bare name, never by the merged row's
    // `qualifier.column`.
    let output_naming = match scope.column_naming() {
        ColumnNaming::JoinRow | ColumnNaming::OutputRow => ColumnNaming::OutputRow,
        ColumnNaming::AsWritten | ColumnNaming::JoinWriteRow => ColumnNaming::AsWritten,
    };
    let having_scope = key_scope.with_column_naming(output_naming);
    crate::planner::select::convert_where_to_filters(&keyed, &having_scope)
}
