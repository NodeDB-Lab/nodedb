// SPDX-License-Identifier: BUSL-1.1

//! The stored columns a plan emits under another name.

use nodedb_physical::physical_plan::{GatheredSource, QueryOp, RenamedColumn};
use nodedb_types::DatabaseId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::plan_children::children;
use crate::control::server::response_shape::redaction::mask_source_collections;

use super::reads::NodeReads;
use super::walk::node_reads;

/// Every stored column `plan` emits under another name, at any depth.
///
/// A rename of a rename names the stored column it started from. A set
/// operation masks its own rows, so its subtree adds none.
pub fn renamed_columns(
    plan: &PhysicalPlan,
    database_id: DatabaseId,
) -> crate::Result<Vec<RenamedColumn>> {
    let mut out: Vec<RenamedColumn> = Vec::new();
    for (qualifier, child) in inputs(plan) {
        for mut renamed in renamed_columns(child, database_id)? {
            if qualifier.is_empty() {
                push(&mut out, renamed);
                continue;
            }
            // A derived side can hold a join of its own. Its rows carry the
            // inner qualifier before the coordinator gathers them, and the
            // side's qualifier after. The value is masked under both.
            if let Some((_, column)) = renamed.output.rsplit_once('.') {
                let outer = RenamedColumn {
                    output: format!("{qualifier}.{column}"),
                    ..renamed.clone()
                };
                push(&mut out, renamed);
                push(&mut out, outer);
                continue;
            }
            renamed.output = format!("{qualifier}.{}", renamed.output);
            push(&mut out, renamed);
        }
    }
    if let PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        sources,
        ..
    }) = plan
    {
        for source in sources {
            if let GatheredSource::Renamed(renamed) = source {
                push(&mut out, renamed.clone());
            }
        }
    }
    let mut reads = NodeReads::default();
    node_reads(plan, &mut reads)?;
    if reads.renames.is_empty() {
        return Ok(out);
    }
    let sources = mask_source_collections(plan, database_id);
    let from_inputs = out.clone();
    for (alias, field) in &reads.renames {
        for origin in from_inputs.iter().filter(|origin| origin.is_under(field)) {
            push(
                &mut out,
                RenamedColumn {
                    output: alias.clone(),
                    ..origin.clone()
                },
            );
        }
        for (collection, column) in stored_columns(&sources, field) {
            push(
                &mut out,
                RenamedColumn {
                    output: alias.clone(),
                    collection: collection.to_string(),
                    column: column.to_string(),
                },
            );
        }
    }
    Ok(out)
}

/// The plans `plan` emits rows of, each with the qualifier its columns carry.
fn inputs(plan: &PhysicalPlan) -> Vec<(&str, &PhysicalPlan)> {
    let PhysicalPlan::Query(op) = plan else {
        return children(plan).into_iter().map(|c| ("", c)).collect();
    };
    match op {
        QueryOp::SetOp { .. } => Vec::new(),
        QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_alias,
            right_alias,
            left_input,
            right_input,
            ..
        } => sides(
            left_alias.as_deref().unwrap_or(left_collection.as_str()),
            left_input.as_deref(),
            right_alias.as_deref().unwrap_or(right_collection.as_str()),
            right_input.as_deref(),
        ),
        QueryOp::NestedLoopJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            ..
        }
        | QueryOp::SortMergeJoin {
            left_collection,
            right_collection,
            left_input,
            right_input,
            ..
        } => sides(
            left_collection.as_str(),
            left_input.as_deref(),
            right_collection.as_str(),
            right_input.as_deref(),
        ),
        QueryOp::LateralTopK {
            outer_plan,
            outer_alias,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            outer_alias,
            ..
        } => vec![(outer_alias.as_str(), &**outer_plan)],
        _ => children(plan).into_iter().map(|c| ("", c)).collect(),
    }
}

fn sides<'p>(
    left: &'p str,
    left_input: Option<&'p PhysicalPlan>,
    right: &'p str,
    right_input: Option<&'p PhysicalPlan>,
) -> Vec<(&'p str, &'p PhysicalPlan)> {
    let left = left_input.map(|input| (left, input));
    let right = right_input.map(|input| (right, input));
    left.into_iter().chain(right).collect()
}

/// The stored columns `field` can name among `sources`.
///
/// A qualifier that names a source picks that source. Any other field is
/// taken from every source, as written and by its column part, so an
/// ambiguous name is masked when one of its sources redacts it.
fn stored_columns<'a>(
    sources: &'a [(String, String)],
    field: &'a str,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    let qualifier = field.split_once('.').map(|(qualifier, _)| qualifier);
    let named = qualifier.filter(|q| sources.iter().any(|(source, _)| source == q));
    let part = field.rsplit_once('.').map(|(_, column)| column);
    sources
        .iter()
        .filter(move |(source, _)| named.is_none_or(|q| source == q))
        .flat_map(move |(_, collection)| {
            std::iter::once(field)
                .chain(part)
                .map(move |column| (collection.as_str(), column))
        })
}

fn push(out: &mut Vec<RenamedColumn>, renamed: RenamedColumn) {
    if !out.contains(&renamed) {
        out.push(renamed);
    }
}

#[cfg(test)]
#[path = "renames_tests.rs"]
mod tests;
