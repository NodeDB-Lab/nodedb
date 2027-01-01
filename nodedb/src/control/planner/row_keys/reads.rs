// SPDX-License-Identifier: BUSL-1.1

//! The names a plan node reads from the rows of its input.

use nodedb_physical::physical_plan::{AggregateSpec, PhysicalPlan, QueryOp, SideRows, SortKeySpec};
use nodedb_query::expr::{ComputedColumn, GroupKeySpec, SqlExpr};
use nodedb_query::expr_parse::referenced_columns;
use nodedb_query::scan_filter::ScanFilter;

use super::emitted::{computed_names, is_star, window_names};
use super::sides::merged_join_sides;
use super::split::match_side_prefix;
use crate::bridge::window_func::WindowFuncSpec;

/// The input of a node and the names the node reads from it.
pub(super) struct NodeReads<'a> {
    pub node: &'static str,
    pub input: &'a PhysicalPlan,
    pub names: Vec<String>,
}

/// The reads of `plan` itself, one entry for each input, without those of its
/// children. Empty for a node that reads no gathered rows by name.
pub(super) fn reads_of(plan: &PhysicalPlan) -> Vec<NodeReads<'_>> {
    let PhysicalPlan::Query(op) = plan else {
        return Vec::new();
    };
    match op {
        QueryOp::HashJoin { .. } => join_reads(op),
        QueryOp::SetOp {
            inputs,
            columns,
            computed,
            ..
        } => inputs
            .iter()
            .zip(columns)
            .enumerate()
            .map(|(index, (input, names))| {
                // The coordinator computes these over the rows of the input.
                let own = computed
                    .get(index)
                    .and_then(|bytes| computed_names(bytes))
                    .unwrap_or_default();
                let names = names.iter().filter(|name| !own.contains(name));
                NodeReads {
                    node: "set operation",
                    input,
                    names: clean(names.cloned().collect()),
                }
            })
            .collect(),
        _ => tail_reads(op).into_iter().collect(),
    }
}

/// What a hash join reads from each side that is a plan of its own.
///
/// A side with a name is read as `name.column`, and its rows hold `column`. A
/// nested join is read by the qualifiers inside it. A read that names no side
/// is left out.
fn join_reads(op: &QueryOp) -> Vec<NodeReads<'_>> {
    let QueryOp::HashJoin {
        left_alias,
        right_alias,
        left_rows,
        right_rows,
        left_input,
        right_input,
        on,
        projection,
        computed_projection,
        join_filters,
        post_filters,
        ..
    } = op
    else {
        return Vec::new();
    };
    let mut names: Vec<String> = on
        .iter()
        .flat_map(|(left, right)| [left.clone(), right.clone()])
        .collect();
    if computed_projection.is_empty() {
        names.extend(projection.iter().map(|item| item.source.clone()));
    } else {
        names.extend(computed_reads(computed_projection));
    }
    names.extend(filter_reads(join_filters));
    names.extend(filter_reads(post_filters));
    [
        (left_input, *left_rows, left_alias),
        (right_input, *right_rows, right_alias),
    ]
    .into_iter()
    .filter_map(|(input, rows, alias)| {
        let input = input.as_deref()?;
        Some(NodeReads {
            node: "join",
            input,
            names: clean(side_reads(&names, input, rows, alias.as_deref())),
        })
    })
    .collect()
}

/// The part of `names` that a join reads from one side, by the keys the rows
/// of that side hold.
fn side_reads(
    names: &[String],
    input: &PhysicalPlan,
    rows: SideRows,
    alias: Option<&str>,
) -> Vec<String> {
    match rows {
        SideRows::Chain => {
            let inner = merged_join_sides(input).unwrap_or_default();
            names
                .iter()
                .filter(|name| match_side_prefix(name, &inner).is_some())
                .cloned()
                .collect()
        }
        SideRows::Plain | SideRows::Derived => {
            let Some(alias) = alias else {
                return Vec::new();
            };
            let alias = [alias.to_string()];
            names
                .iter()
                .filter_map(|name| match_side_prefix(name, &alias))
                .map(|(_, column)| column.to_string())
                .collect()
        }
    }
}

/// What a tail or an aggregate reads from its input.
fn tail_reads(op: &QueryOp) -> Option<NodeReads<'_>> {
    match op {
        QueryOp::PostProcess {
            input,
            filters,
            projection,
            computed_columns,
            window_functions,
            sort_keys,
            ..
        } => {
            let mut names = filter_reads(filters);
            names.extend(window_reads(window_functions));
            // A later step of the tail reads what an earlier step computes.
            let windows = window_names(window_functions)?;
            let computed = computed_names(computed_columns)?;
            names.extend(
                computed_reads(computed_columns)
                    .into_iter()
                    .filter(|name| !windows.contains(name)),
            );
            names.extend(
                sort_reads(sort_keys)
                    .into_iter()
                    .chain(projection.iter().cloned())
                    .filter(|name| !windows.contains(name) && !computed.contains(name)),
            );
            Some(NodeReads {
                node: "query tail",
                input,
                names: clean(names),
            })
        }
        QueryOp::Aggregate {
            input: Some(input),
            group_by,
            aggregates,
            filters,
            ..
        } => {
            let mut names = filter_reads(filters);
            names.extend(group_by.iter().flat_map(group_reads));
            names.extend(aggregates.iter().flat_map(aggregate_reads));
            Some(NodeReads {
                node: "aggregate",
                input,
                names: clean(names),
            })
        }
        _ => None,
    }
}

/// `names` without stars and doubles, in the order of the first read.
fn clean(names: Vec<String>) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    names
        .into_iter()
        .filter(|name| !name.is_empty() && !is_star(name) && seen.insert(name.clone()))
        .collect()
}

fn filter_reads(bytes: &[u8]) -> Vec<String> {
    if bytes.is_empty() {
        return Vec::new();
    }
    zerompk::from_msgpack::<Vec<ScanFilter>>(bytes)
        .map(|filters| ScanFilter::referenced_fields(&filters))
        .unwrap_or_default()
}

fn computed_reads(bytes: &[u8]) -> Vec<String> {
    if bytes.is_empty() {
        return Vec::new();
    }
    zerompk::from_msgpack::<Vec<ComputedColumn>>(bytes)
        .map(|columns| {
            columns
                .iter()
                .flat_map(|column| referenced_columns(&column.expr))
                .collect()
        })
        .unwrap_or_default()
}

fn window_reads(bytes: &[u8]) -> Vec<String> {
    if bytes.is_empty() {
        return Vec::new();
    }
    zerompk::from_msgpack::<Vec<WindowFuncSpec>>(bytes)
        .map(|specs| {
            specs
                .iter()
                .flat_map(|spec| {
                    spec.args
                        .iter()
                        .chain(&spec.partition_by)
                        .chain(spec.order_by.iter().map(|key| &key.expr))
                        .flat_map(referenced_columns)
                })
                .collect()
        })
        .unwrap_or_default()
}

fn sort_reads(keys: &[SortKeySpec]) -> Vec<String> {
    keys.iter()
        .flat_map(|key| referenced_columns(&key.expr))
        .collect()
}

fn group_reads(key: &GroupKeySpec) -> Vec<String> {
    match (&key.expr, &key.field) {
        (Some(expr), _) => referenced_columns(expr),
        (None, Some(field)) => vec![field.clone()],
        (None, None) => Vec::new(),
    }
}

fn aggregate_reads(spec: &AggregateSpec) -> Vec<String> {
    match &spec.expr {
        Some(SqlExpr::Literal(_)) => Vec::new(),
        Some(expr) => referenced_columns(expr),
        None => vec![spec.field.clone()],
    }
}
