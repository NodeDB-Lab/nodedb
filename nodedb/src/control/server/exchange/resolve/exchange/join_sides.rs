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
pub(in crate::control::server::exchange::resolve) fn merged_join_sides(
    plan: &PhysicalPlan,
) -> Option<Vec<String>> {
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
            projection,
            computed_projection,
            ..
        } => {
            if !projection.is_empty() || !computed_projection.is_empty() {
                return None;
            }
            if !add_nested(&mut sides, left_input.as_deref()) {
                add_side(&mut sides, left_alias.as_deref(), left_collection);
            }
            if !add_nested(&mut sides, right_input.as_deref()) {
                add_side(&mut sides, right_alias.as_deref(), right_collection);
            }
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
            if !add_nested(&mut sides, left_input.as_deref()) {
                add_side(&mut sides, None, left_collection);
            }
            if !add_nested(&mut sides, right_input.as_deref()) {
                add_side(&mut sides, None, right_collection);
            }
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
            if !add_nested(&mut sides, Some(outer_plan)) {
                add_name(&mut sides, outer_alias);
            }
            add_name(&mut sides, lateral_alias);
        }
        _ => return None,
    }
    Some(sides)
}

/// Whether a join side is a derived relation that carries a name of its own.
///
/// Such a side reads no collection and has an alias. The nested side of a
/// chain of joins reads no collection either when its first relation is
/// embedded, as an array read or an index lookup is. The planner gives it no
/// alias, and the outer query still reads its relations by their own
/// qualifiers.
pub(super) fn names_derived_side(collection: &str, alias: Option<&str>) -> bool {
    collection.is_empty() && alias.is_some_and(|alias| !alias.is_empty())
}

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

/// A side is keyed by its alias, else by its collection name without the
/// database qualifier, as the join handlers key it.
fn add_side(sides: &mut Vec<String>, alias: Option<&str>, collection: &QualifiedCollection) {
    let stored = collection.as_str();
    let bare = stored.split_once('/').map_or(stored, |(_, bare)| bare);
    add_name(sides, alias.unwrap_or(bare));
}

fn add_nested(sides: &mut Vec<String>, input: Option<&PhysicalPlan>) -> bool {
    let Some(nested) = input.and_then(merged_join_sides) else {
        return false;
    };
    for side in nested {
        add_name(sides, &side);
    }
    true
}

fn add_name(sides: &mut Vec<String>, name: &str) {
    if !name.is_empty() && !sides.iter().any(|side| side == name) {
        sides.push(name.to_string());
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

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::JoinProjection;
    use nodedb_types::DatabaseId;

    fn hash_join(projection: Vec<JoinProjection>, computed_projection: Vec<u8>) -> PhysicalPlan {
        PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "t_strict"),
            right_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "r_strict"),
            left_alias: Some("t".into()),
            right_alias: Some("r".into()),
            on: vec![("g".into(), "rg".into())],
            join_type: "inner".into(),
            limit: 0,
            projection,
            computed_projection,
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: None,
            right_input: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_bitmap: None,
            right_bitmap: None,
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
        })
    }

    #[test]
    fn merged_join_sides_skips_projected_hash_join() {
        assert_eq!(
            merged_join_sides(&hash_join(Vec::new(), Vec::new())),
            Some(vec!["t".to_string(), "r".to_string()])
        );
        assert_eq!(
            merged_join_sides(&hash_join(
                vec![JoinProjection {
                    source: "t.n + 1".into(),
                    output: "t.n + 1".into(),
                }],
                Vec::new(),
            )),
            None
        );
        assert_eq!(merged_join_sides(&hash_join(Vec::new(), vec![1])), None);
    }
}
