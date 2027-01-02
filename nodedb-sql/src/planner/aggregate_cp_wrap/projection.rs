// SPDX-License-Identifier: Apache-2.0

//! Grouped output projection: the SELECT list restated over the group rows.

use nodedb_query::working_field::is_working_field;

use super::expression::{GroupRowNames, group_row_columns};
use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::normalize_ident;
use crate::planner::agg_bind::{BindName, bind_aggregate_calls};
use crate::planner::agg_naming::{
    aggregate_final_name, aggregate_row_name, group_key_final_names, group_key_row_names,
};
use crate::planner::aggregate_order::compute_output_order_by_item;
use crate::planner::compare_type::group_row_column_types;
use crate::planner::cp_projection::ast_calls_sequence_accessor;
use crate::planner::group_key_bind::{
    GroupKeyColumns, computed_key_row_names, require_grouped_columns,
};
use crate::planner::select::helpers::unaliased_item_name;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::plan::{first_sequence_accessor, referenced_columns};
use crate::types::{
    AggOutputSlot, AggregateExpr, Projection, SqlExpr, SqlPlan, TimeseriesAggOutput,
    TimeseriesScanPlan,
};
use sqlparser::ast;

/// The names a grouped plan's finalized rows carry.
pub(super) struct GroupRow<'a> {
    /// The GROUP BY keys as planned.
    group_by: &'a [SqlExpr],
    /// Each key's name before any alias rename: the bare column, or
    /// `group_{index}` for a computed key.
    key_names: Vec<String>,
    /// Each key's name in the finalized row.
    row_names: Vec<String>,
    /// The computed aggregates. Each one's alias is its name in the row.
    aggregates: &'a [AggregateExpr],
}

impl<'a> GroupRow<'a> {
    /// The row names of `plan`, a grouped `Aggregate` or an aggregating
    /// timeseries scan.
    pub(super) fn of(plan: &'a SqlPlan) -> Result<Self> {
        match plan {
            SqlPlan::Aggregate {
                group_by,
                group_by_aliases,
                aggregates,
                ..
            } => {
                let key_names = key_names(group_by);
                // The aggregate renames an aliased key to its alias, unless
                // another cell of the row ends under that name.
                let aggregate_names: Vec<&str> =
                    aggregates.iter().map(|a| a.alias.as_str()).collect();
                let row_names =
                    group_key_final_names(&key_names, group_by_aliases, &aggregate_names);
                Ok(Self {
                    group_by,
                    key_names,
                    row_names,
                    aggregates,
                })
            }
            SqlPlan::TimeseriesScan(scan) => Self::of_timeseries(scan),
            other => Err(SqlError::Unsupported {
                detail: format!("a grouped SELECT list over a {} plan", other.variant_name()),
            }),
        }
    }

    /// The row names of an aggregating timeseries scan. Its rows carry every
    /// key under the output name `scan.output` gives it.
    fn of_timeseries(scan: &'a TimeseriesScanPlan) -> Result<Self> {
        let key_names = key_names(&scan.group_keys);
        let row_names = scan
            .group_keys
            .iter()
            .map(|key| {
                scan.output
                    .iter()
                    .find(|column| match (column, key) {
                        (
                            TimeseriesAggOutput::GroupColumn { name, .. },
                            SqlExpr::Column { name: key_name, .. },
                        ) => name == key_name,
                        (TimeseriesAggOutput::Bucket { .. }, SqlExpr::Column { .. }) => false,
                        (TimeseriesAggOutput::Bucket { .. }, _) => true,
                        _ => false,
                    })
                    .and_then(|column| column.key_and_name(&scan.aggregates))
                    .map(|(_, name)| name)
                    .ok_or_else(|| SqlError::Unsupported {
                        detail: format!(
                            "the grouped timeseries scan of '{}' emits no column for its \
                             GROUP BY key {key:?}",
                            scan.collection
                        ),
                    })
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            group_by: &scan.group_keys,
            key_names,
            row_names,
            aggregates: &scan.aggregates,
        })
    }

    /// The renames that read an expression over the input relations, with
    /// its computed keys bound, from the finalized row.
    fn names(&self) -> GroupRowNames {
        // An aggregate aliased to a key's row name carries a key of its own
        // until the row takes its final names.
        let shadowed = self.aggregates.iter().filter_map(|aggregate| {
            let from = aggregate_row_name(&aggregate.alias, &self.key_names);
            let to = aggregate_final_name(&aggregate.alias, &self.key_names, &self.row_names);
            (from != aggregate.alias).then_some(((None, from), to))
        });
        GroupRowNames {
            renames: self
                .group_by
                .iter()
                .zip(&self.key_names)
                .zip(&self.row_names)
                .map(|((key, from), to)| {
                    let table = match key {
                        SqlExpr::Column { table, .. } => table.clone(),
                        _ => None,
                    };
                    ((table, from.clone()), to.clone())
                })
                .chain(shadowed)
                .collect(),
        }
    }
}

/// The name the finalized group rows of `plan` carry the GROUP BY column
/// `field` under. `field` names the column as the grouped input rows key
/// it: bare, or `qualifier.column` over a join's merged rows. `None` when no
/// GROUP BY key is that column.
pub(crate) fn group_row_column(plan: &SqlPlan, field: &str) -> Result<Option<String>> {
    let row = GroupRow::of(plan)?;
    Ok(row
        .group_by
        .iter()
        .zip(&row.row_names)
        .find_map(|(key, row_name)| match key {
            SqlExpr::Column { table, name } if names_field(table.as_deref(), name, field) => {
                Some(row_name.clone())
            }
            _ => None,
        }))
}

/// `expr`, an expression over the input relations with its computed GROUP
/// BY keys bound, read from the finalized group rows of `plan`. Each column
/// drops its qualifier and takes the name the rows carry it under. A
/// reference to a scalar subquery's value keeps its working qualifier.
pub(crate) fn group_row_expr(plan: &SqlPlan, expr: SqlExpr) -> Result<SqlExpr> {
    Ok(group_row_columns(expr, &GroupRow::of(plan)?.names()))
}

/// Whether the column `table.name` is the input field `field`. A qualifier
/// on only one side names the same column as none.
fn names_field(table: Option<&str>, name: &str, field: &str) -> bool {
    match field.rsplit_once('.') {
        Some((qualifier, column)) => column == name && table.is_none_or(|table| table == qualifier),
        None => field == name,
    }
}

/// The pre-rename row name of each GROUP BY key.
fn key_names(group_by: &[SqlExpr]) -> Vec<String> {
    group_key_row_names(group_by)
}

/// The projection restating `plan`'s output columns in SELECT-list order.
///
/// A bare GROUP BY key or a bare aggregate reads its row column. A sequence
/// accessor item becomes a [`Projection::CpComputed`] entry. Any other item
/// becomes a [`Projection::Computed`] entry evaluated over the group row:
/// `ROUND(AVG(v), 1)`, `SUM(a) / COUNT(*)`, `CASE WHEN COUNT(*) > 1 ...`,
/// `UPPER(host)` over the key `host`, or a literal.
pub(super) fn aggregate_cp_projection(
    plan: &SqlPlan,
    items: &[ast::SelectItem],
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<Vec<Projection>> {
    let row = GroupRow::of(plan)?;
    let names = row.names();
    let by_item = compute_output_order_by_item(items, row.group_by, functions, scope)?;
    // An item resolves against the input relations, so an unknown column is
    // the usual resolve error, and against the group row's names, so a
    // computed key (`group_0`) and an aggregate (`avg(v)`) are addressable.
    // The reference check below then narrows to those names: the finalized
    // group row carries nothing else.
    let row_scope = scope.with_output_names(
        row.key_names
            .iter()
            .chain(&row.row_names)
            .cloned()
            .chain(row.aggregates.iter().map(|a| a.alias.clone())),
    );
    // Over joins, validate column qualifiers against `row.group_by` before
    // `group_row_columns` drops qualifiers, so `o.id` never matches a group
    // key `u.id` merely because their bare column name matches.
    let multi_table = scope.tables.len() > 1;
    let pre_rename_readable: Vec<String> = computed_key_row_names(row.group_by)
        .into_iter()
        .chain(row.aggregates.iter().map(|a| a.alias.clone()))
        .collect();
    let multi_row_scope = multi_table.then(|| scope.with_output_names(pre_rename_readable.clone()));
    let typed_group_cols = group_row_column_types(
        row.group_by,
        &row.key_names,
        &row.row_names,
        row.aggregates,
        scope,
        false,
    );
    let bind_scope = multi_row_scope.as_ref().unwrap_or(&row_scope);
    let eval_scope = bind_scope.with_typed_output_columns(typed_group_cols);
    let readable: Vec<&str> = row
        .row_names
        .iter()
        .map(String::as_str)
        .chain(row.aggregates.iter().map(|a| a.alias.as_str()))
        .collect();
    // A sub-expression equal to a computed key reads the key's row column.
    let keys = GroupKeyColumns::new(row.group_by, bind_scope);

    let mut projection = Vec::with_capacity(items.len());
    for (item, slots) in items.iter().zip(by_item) {
        let (expr, alias) = match item {
            ast::SelectItem::UnnamedExpr(expr) => (expr, unaliased_item_name(expr)),
            ast::SelectItem::ExprWithAlias { expr, alias } => (expr, normalize_ident(alias)),
            ast::SelectItem::ExprWithAliases { .. }
            | ast::SelectItem::Wildcard(_)
            | ast::SelectItem::QualifiedWildcard(..) => continue,
        };
        if ast_calls_sequence_accessor(expr) {
            let cp_scope = eval_scope.clone().allowing_cp_functions();
            let converted = convert_expr(&keys.bind(expr), &ColumnScope::Relations(&cp_scope))?;
            if let Some(name) = first_sequence_accessor(&converted) {
                if contains_aggregate(expr, functions) {
                    return Err(SqlError::SequencePerRowUnsupported {
                        name: name.to_string(),
                    });
                }
                if multi_table {
                    require_grouped_columns(
                        &converted,
                        row.group_by,
                        &pre_rename_readable,
                        &cp_scope,
                    )?;
                }
                let expr = group_row_columns(converted, &names);
                require_group_row_columns(&expr, &readable)?;
                projection.push(Projection::CpComputed { expr, alias });
                continue;
            }
        }
        if item_reads_its_slots(expr, &slots, functions) {
            for slot in slots {
                projection.push(Projection::Column(slot_row_name(slot, &row)?));
            }
            continue;
        }
        let expr = computed_over_group_row(expr, &row, &keys, bind_scope, &eval_scope, functions)?;
        if multi_table {
            require_grouped_columns(&expr, row.group_by, &pre_rename_readable, &eval_scope)?;
        }
        let expr = group_row_columns(expr, &names);
        require_group_row_columns(&expr, &readable)?;
        projection.push(Projection::Computed { expr, alias });
    }
    Ok(projection)
}

/// Whether a SELECT list over a plan grouped by `group_by` holds an item the
/// grouped plan does not emit as one of its columns, so a tail must evaluate
/// it over the group rows.
pub(crate) fn items_need_group_row_tail(
    group_by: &[SqlExpr],
    items: &[ast::SelectItem],
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<bool> {
    let by_item = compute_output_order_by_item(items, group_by, functions, scope)?;
    Ok(items.iter().zip(&by_item).any(|(item, slots)| match item {
        ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. } => {
            !item_reads_its_slots(expr, slots, functions)
        }
        ast::SelectItem::ExprWithAliases { .. }
        | ast::SelectItem::Wildcard(_)
        | ast::SelectItem::QualifiedWildcard(..) => false,
    }))
}

/// Whether the item is exactly its output slots: one bare GROUP BY key or one
/// bare aggregate. `GROUPING(col)` items are slots too.
fn item_reads_its_slots(
    expr: &ast::Expr,
    slots: &[AggOutputSlot],
    functions: &FunctionRegistry,
) -> bool {
    match slots {
        [AggOutputSlot::GroupKey(_)] => true,
        [AggOutputSlot::Aggregate(_)] => {
            !crate::aggregate_walk::computes_over_aggregate(expr, functions)
        }
        [] => false,
        // Several slots from one item: `GROUPING(a) + GROUPING(b)` or an
        // expression over several aggregates. An expression over aggregates
        // is evaluated; a GROUPING pair keeps its slots.
        _ => !contains_aggregate(expr, functions),
    }
}

/// `expr` with each aggregate call and each computed GROUP BY key bound to
/// the column the group row carries it under, converted against the group
/// row's names.
///
/// A SELECT item names input columns, never another item's output alias, so
/// no alias substitution applies.
fn computed_over_group_row(
    expr: &ast::Expr,
    row: &GroupRow<'_>,
    keys: &GroupKeyColumns<'_>,
    bind_scope: &TableScope,
    eval_scope: &TableScope,
    functions: &FunctionRegistry,
) -> Result<SqlExpr> {
    let mut known = row.aggregates.to_vec();
    let bound = bind_aggregate_calls(
        expr,
        &[],
        &mut known,
        functions,
        BindName::Output,
        bind_scope,
    )?;
    if known.len() != row.aggregates.len() {
        return Err(SqlError::Unsupported {
            detail: format!("the grouped plan computes no aggregate for `{expr}`"),
        });
    }
    convert_expr(&keys.bind(&bound), &ColumnScope::Relations(eval_scope))
}

/// Refuse an item that reads a column the finalized group row does not
/// carry: a column that is neither a GROUP BY key nor inside an aggregate.
/// A scalar subquery's value is joined beside the group row under a working
/// key, so an item reads it.
///
/// A column inside a GROUP BY expression is not a key by itself. With
/// `GROUP BY x / 0`, the item `x` reads no key, as PostgreSQL rules. The item
/// `x / 0` reads the key, and the key binding has already rewritten it to
/// the key's row column.
fn require_group_row_columns(expr: &SqlExpr, readable: &[&str]) -> Result<()> {
    match referenced_columns(expr).into_iter().find(|column| {
        !is_working_field(column)
            && !readable
                .iter()
                .any(|name| name.eq_ignore_ascii_case(column))
    }) {
        Some(column) => Err(SqlError::UngroupedColumn { column }),
        None => Ok(()),
    }
}

/// The key a finalized group row carries one output slot under.
fn slot_row_name(slot: AggOutputSlot, row: &GroupRow<'_>) -> Result<String> {
    match slot {
        AggOutputSlot::GroupKey(index) => row.row_names.get(index).cloned(),
        AggOutputSlot::Aggregate(index) => row.aggregates.get(index).map(|a| a.alias.clone()),
    }
    .ok_or_else(|| SqlError::Unsupported {
        detail: format!("aggregate output slot {slot:?} names no output column"),
    })
}

#[cfg(test)]
mod tests {
    use super::names_field;

    /// A qualified field names a key of its qualifier or a bare key. A bare
    /// field names a key of that column under any qualifier.
    #[test]
    fn a_field_names_its_group_key_column() {
        assert!(names_field(None, "cust_id", "o.cust_id"));
        assert!(names_field(Some("o"), "cust_id", "o.cust_id"));
        assert!(names_field(None, "cust_id", "cust_id"));
        assert!(!names_field(Some("u"), "cust_id", "o.cust_id"));
        assert!(!names_field(None, "k", "o.cust_id"));
    }
}
