// SPDX-License-Identifier: BUSL-1.1

//! The side qualifiers of a gathered join body.
//!
//! A join emits rows keyed `qualifier.column`. An unmatched row of an outer
//! join holds no key of the missing side, so the gathered rows alone cannot
//! say which qualifiers are join sides. The plan can.

use nodedb_physical::physical_plan::{GatheredSource, PhysicalPlan, QueryOp};
use nodedb_types::id::QualifiedCollection;

/// The qualifier of every side `plan` joins, or `None` when `plan` emits no
/// merged join rows. Looks through `Exchange`, `UnbudgetedScan`, and
/// pass-through `PostProcess`.
pub(super) fn merged_join_sides(plan: &PhysicalPlan) -> Option<Vec<String>> {
    let PhysicalPlan::Query(op) = plan else {
        return None;
    };
    let mut sides = Vec::new();
    match op {
        QueryOp::Exchange(exchange) => return merged_join_sides(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => return merged_join_sides(inner),
        QueryOp::PostProcess {
            input, projection, ..
        } if projection.is_empty() => return merged_join_sides(input),
        QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_alias,
            right_alias,
            left_input,
            right_input,
            ..
        } => {
            add_side(&mut sides, left_alias.as_deref(), left_collection);
            add_side(&mut sides, right_alias.as_deref(), right_collection);
            add_nested(&mut sides, left_input.as_deref());
            add_nested(&mut sides, right_input.as_deref());
        }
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
        } => {
            add_side(&mut sides, None, left_collection);
            add_side(&mut sides, None, right_collection);
            add_nested(&mut sides, left_input.as_deref());
            add_nested(&mut sides, right_input.as_deref());
        }
        QueryOp::LateralTopK {
            outer_plan,
            outer_alias,
            lateral_alias,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            outer_alias,
            lateral_alias,
            ..
        } => {
            add_name(&mut sides, outer_alias);
            add_name(&mut sides, lateral_alias);
            add_nested(&mut sides, Some(outer_plan));
        }
        _ => return None,
    }
    Some(sides)
}

/// Record that the gathered rows are merged join rows of `sides`.
pub(super) fn record_join_sides(sources: &mut Vec<GatheredSource>, sides: Option<Vec<String>>) {
    let recorded = sources
        .iter()
        .any(|source| matches!(source, GatheredSource::MergedJoin(_)));
    if let Some(sides) = sides
        && !recorded
    {
        sources.push(GatheredSource::MergedJoin(sides));
    }
}

/// A side is keyed by its alias, else by its collection name without the
/// database qualifier, as the join handlers key it.
fn add_side(sides: &mut Vec<String>, alias: Option<&str>, collection: &QualifiedCollection) {
    let stored = collection.as_str();
    let bare = stored.split_once('/').map_or(stored, |(_, bare)| bare);
    add_name(sides, alias.unwrap_or(bare));
}

fn add_nested(sides: &mut Vec<String>, input: Option<&PhysicalPlan>) {
    for side in input.and_then(merged_join_sides).unwrap_or_default() {
        add_name(sides, &side);
    }
}

fn add_name(sides: &mut Vec<String>, name: &str) {
    if !name.is_empty() && !sides.iter().any(|side| side == name) {
        sides.push(name.to_string());
    }
}
