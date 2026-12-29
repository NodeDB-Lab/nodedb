// SPDX-License-Identifier: BUSL-1.1

//! Shared GROUP BY key naming rule.
//!
//! A computed (non-column) GROUP BY key needs one canonical name shared by the
//! planner spec (the name the Data-Plane executor emits the evaluated value
//! under) and the response shaper (the `lookup_key` it reads that value back
//! by). Deriving both from this single helper guarantees they can never
//! diverge — a mismatch would surface the key value as a NULL cell.
//!
//! The name is index-based (`group_{index}`), not the SELECT alias: it is a
//! purely internal executor↔shaper handshake. The alias only ever reaches the
//! shaper's `display_name`, derived separately from `SqlPlan::Aggregate`'s
//! `group_by_aliases`.
//!
//! The rule itself lives in `nodedb_sql::planner::agg_naming`, because the
//! planner projects these names when it wraps an aggregate in a
//! Control-Plane-computed projection. Both sides call the same function.

use nodedb_physical::physical_plan::{AggregateSpec, GroupKeySpec};
use nodedb_sql::types_expr::SqlExpr;

/// The canonical internal name for a computed GROUP BY key: a stable
/// `group_{index}` placeholder. Used as both the executor output name and the
/// shaper lookup key for a non-column key.
pub(in crate::control::planner::sql_plan_convert) fn computed_group_key_name(
    index: usize,
) -> String {
    nodedb_sql::planner::agg_naming::computed_group_key_name(index)
}

/// The output/lookup name for the GROUP BY key at `index` of `keys`. A bare
/// column keeps its own (unqualified) column name so bare-column output stays
/// byte-identical to the string-keyed form. A computed expression, and a
/// column whose name another relation's key shares, use
/// [`computed_group_key_name`].
pub(in crate::control::planner::sql_plan_convert) fn group_key_output_name(
    keys: &[SqlExpr],
    index: usize,
) -> String {
    nodedb_sql::planner::agg_naming::group_key_row_name(keys, index)
}

/// Give each aggregate whose alias is a GROUP BY key's row name a row key of
/// its own, so a group row holds both values.
pub(in crate::control::planner::sql_plan_convert) fn separate_aggregate_keys(
    group_by: &[GroupKeySpec],
    aggregates: &mut [AggregateSpec],
) {
    let row_names: Vec<String> = group_by
        .iter()
        .map(|spec| spec.output_name.clone())
        .collect();
    for agg in aggregates {
        let alias = agg.user_alias.as_deref().unwrap_or(&agg.alias);
        let key = nodedb_sql::planner::agg_naming::aggregate_row_name(alias, &row_names);
        if key != alias {
            agg.user_alias = Some(key);
        }
    }
}
