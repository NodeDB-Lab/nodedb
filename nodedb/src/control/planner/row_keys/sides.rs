// SPDX-License-Identifier: BUSL-1.1

//! The side qualifiers of the rows a join emits.
//!
//! A join emits rows keyed `qualifier.column`. An unmatched row of an outer
//! join holds no key of the missing side, so the gathered rows alone cannot
//! say which qualifiers are join sides. The plan can.

use nodedb_physical::physical_plan::{JoinProjection, PhysicalPlan, QueryOp, SideRows};
use nodedb_query::expr::{ComputedColumn, SqlExpr};
use nodedb_types::id::QualifiedCollection;

/// The qualifier of every side `plan` joins, or `None` when `plan` emits no
/// merged join rows. Looks through `Exchange`, `UnbudgetedScan`, and
/// pass-through `PostProcess`.
pub(crate) fn merged_join_sides(plan: &PhysicalPlan) -> Option<Vec<String>> {
    let PhysicalPlan::Query(op) = plan else {
        return None;
    };
    let mut sides = Vec::new();
    match op {
        QueryOp::Exchange(exchange) => return merged_join_sides(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => return merged_join_sides(inner),
        // The bare names of a named relation end the sides of its body.
        QueryOp::PostProcess {
            input_rows: SideRows::Derived,
            ..
        } => return None,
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
            left_rows,
            right_rows,
            projection,
            computed_projection,
            ..
        } => {
            // The sides of a named relation's body end at its name.
            if *left_rows == SideRows::Derived || !add_nested(&mut sides, left_input.as_deref()) {
                add_side(&mut sides, left_alias.as_deref(), left_collection);
            }
            if *right_rows == SideRows::Derived || !add_nested(&mut sides, right_input.as_deref()) {
                add_side(&mut sides, right_alias.as_deref(), right_collection);
            }
            if !keeps_side_keys(&sides, projection, computed_projection) {
                return None;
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
        // Branches with no column positions keep the keys of their rows. They
        // pair by key, so each of them joins the same sides.
        QueryOp::SetOp {
            inputs, columns, ..
        } if columns.iter().all(Vec::is_empty) => {
            let (first, rest) = inputs.split_first()?;
            let first = merged_join_sides(first)?;
            return rest
                .iter()
                .all(|branch| merged_join_sides(branch).as_ref() == Some(&first))
                .then_some(first);
        }
        _ => return None,
    }
    Some(sides)
}

/// Whether the rows a join emits still hold a column under its side's
/// qualifier.
///
/// A join with no column list emits every merged key. A column list renames
/// most columns to their output names. Below a sort or a LIMIT it passes a
/// column through as `side.column`, and the tail then reads it by its bare
/// name. An expression whose text starts with `side.` is no such column.
fn keeps_side_keys(
    sides: &[String],
    projection: &[JoinProjection],
    computed_projection: &[u8],
) -> bool {
    let of_a_side = |key: &str| {
        sides.iter().any(|side| {
            key.strip_prefix(side.as_str())
                .is_some_and(|rest| rest.len() > 1 && rest.starts_with('.'))
        })
    };
    if !computed_projection.is_empty() {
        // The executor reports a list that does not decode when it runs it.
        return zerompk::from_msgpack::<Vec<ComputedColumn>>(computed_projection).is_ok_and(
            |columns| {
                columns.iter().any(|column| {
                    matches!(&column.expr, SqlExpr::Column(name) if *name == column.alias)
                        && of_a_side(&column.alias)
                })
            },
        );
    }
    projection.is_empty()
        || projection
            .iter()
            .any(|column| column.source == column.output && of_a_side(&column.output))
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

#[cfg(test)]
mod tests {
    use super::*;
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
            left_rows: Default::default(),
            right_rows: Default::default(),
        })
    }

    fn moved(source: &str, output: &str) -> JoinProjection {
        JoinProjection {
            source: source.into(),
            output: output.into(),
        }
    }

    fn computed(columns: &[(&str, SqlExpr)]) -> Vec<u8> {
        let columns: Vec<ComputedColumn> = columns
            .iter()
            .map(|(alias, expr)| ComputedColumn {
                alias: (*alias).into(),
                expr: expr.clone(),
            })
            .collect();
        zerompk::to_msgpack_vec(&columns).expect("encode computed columns")
    }

    fn both() -> Option<Vec<String>> {
        Some(vec!["t".to_string(), "r".to_string()])
    }

    #[test]
    fn a_join_that_renames_every_column_has_no_sides() {
        assert_eq!(
            merged_join_sides(&hash_join(Vec::new(), Vec::new())),
            both()
        );
        assert_eq!(
            merged_join_sides(&hash_join(vec![moved("t.id", "id")], Vec::new())),
            None
        );
        let column = SqlExpr::Column("t.n".into());
        assert_eq!(
            merged_join_sides(&hash_join(
                Vec::new(),
                computed(&[("n", column.clone()), ("t.n + 1", column)]),
            )),
            None
        );
    }

    /// Mutation: answer `None` for any column list, and a sort above the join
    /// reads each bare name as NULL.
    #[test]
    fn a_join_that_passes_a_column_through_keeps_its_sides() {
        assert_eq!(
            merged_join_sides(&hash_join(
                vec![moved("t.id", "t.id"), moved("r.name", "name")],
                Vec::new(),
            )),
            both()
        );
        assert_eq!(
            merged_join_sides(&hash_join(
                Vec::new(),
                computed(&[
                    ("t.id", SqlExpr::Column("t.id".into())),
                    ("m", SqlExpr::Column("t.n".into())),
                ]),
            )),
            both()
        );
    }
}
