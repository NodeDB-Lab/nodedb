// SPDX-License-Identifier: BUSL-1.1

//! How a gathered join body records its side qualifiers and their
//! collections.
//!
//! [`merged_join_sides`] states which qualifiers the rows of a plan carry.

use nodedb_physical::physical_plan::{GatheredSource, PhysicalPlan, QueryOp};
use nodedb_types::id::QualifiedCollection;

pub(in crate::control::server::exchange::resolve) use crate::control::planner::row_keys::merged_join_sides;

/// Record that the gathered rows are merged join rows of `sides`.
pub(in crate::control::server::exchange::resolve) fn record_join_sides(
    sources: &mut Vec<GatheredSource>,
    sides: Option<Vec<String>>,
) {
    let recorded = sources
        .iter()
        .any(|source| matches!(source, GatheredSource::MergedJoin(_)));
    if let Some(sides) = sides
        && !recorded
    {
        sources.push(GatheredSource::MergedJoin(sides));
    }
}

/// Map each join side qualifier to its bare stored collection name when that
/// side is a single direct collection (not a nested body).
///
/// Used by merged-join re-keying so a re-keyed column takes the redaction
/// rules of its own side's collection only (R7).
pub(in crate::control::server::exchange::resolve) fn merged_join_side_collections(
    plan: &PhysicalPlan,
) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    collect_side_collections(plan, &mut out);
    out
}

fn collect_side_collections(
    plan: &PhysicalPlan,
    out: &mut std::collections::HashMap<String, String>,
) {
    let PhysicalPlan::Query(op) = plan else {
        return;
    };
    match op {
        QueryOp::Exchange(exchange) => collect_side_collections(&exchange.child, out),
        QueryOp::UnbudgetedScan(inner) => collect_side_collections(inner, out),
        QueryOp::PostProcess {
            input, projection, ..
        } if projection.is_empty() => collect_side_collections(input, out),
        QueryOp::HashJoin {
            left_collection,
            right_collection,
            left_alias,
            right_alias,
            left_input,
            right_input,
            projection,
            computed_projection,
            ..
        } => {
            if !projection.is_empty() || !computed_projection.is_empty() {
                return;
            }
            record_side_collection(
                left_input.as_deref(),
                left_alias.as_deref(),
                left_collection,
                out,
            );
            record_side_collection(
                right_input.as_deref(),
                right_alias.as_deref(),
                right_collection,
                out,
            );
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
            record_side_collection(left_input.as_deref(), None, left_collection, out);
            record_side_collection(right_input.as_deref(), None, right_collection, out);
        }
        QueryOp::LateralTopK {
            outer_plan,
            inner_collection,
            lateral_alias,
            ..
        }
        | QueryOp::LateralLoop {
            outer_plan,
            inner_collection,
            lateral_alias,
            ..
        } => {
            collect_side_collections(outer_plan, out);
            let bare = bare_collection(inner_collection);
            if !lateral_alias.is_empty() && !bare.is_empty() {
                out.insert(lateral_alias.clone(), bare.to_string());
            }
        }
        _ => {}
    }
}

fn bare_collection(collection: &QualifiedCollection) -> &str {
    let stored = collection.as_str();
    stored.split_once('/').map_or(stored, |(_, bare)| bare)
}

fn record_side_collection(
    input: Option<&PhysicalPlan>,
    alias: Option<&str>,
    collection: &QualifiedCollection,
    out: &mut std::collections::HashMap<String, String>,
) {
    if let Some(child) = input {
        collect_side_collections(child, out);
        return;
    }
    let bare = bare_collection(collection);
    let side = alias.unwrap_or(bare);
    if !side.is_empty() && !bare.is_empty() {
        out.insert(side.to_string(), bare.to_string());
    }
}
