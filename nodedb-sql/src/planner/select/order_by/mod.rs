// SPDX-License-Identifier: Apache-2.0

//! ORDER BY processing and search-trigger detection.
//!
//! Splits responsibilities into focused modules:
//!
//! - `apply` — `apply_order_by` entry point: maps an ORDER BY clause to
//!   either sort keys on a scan or a search-shaped plan when the leading
//!   sort expression matches a `SearchTrigger`.
//! - `projection` — `try_hybrid_from_projection` fallback: when no ORDER BY
//!   drives the conversion, scan the SELECT list for a hybrid-search trigger.
//! - `aliases` — alias resolution between ORDER BY and SELECT projection.
//! - `positions` — `ORDER BY 2` rewritten to the SELECT-list column it names.
//! - `star_columns` — the columns a `*` counts as for a positional key.
//! - `computed_alias` — a sort key on a computed alias sorts by its expression.
//! - `group_by_all` — `GROUP BY ALL` rewritten to the keys it names.
//! - `group_keys` — ORDER BY and DISTINCT ON keys over finalized group rows.
//! - `triggers` — generic `SearchTrigger` → `SqlPlan` detection.
//! - `hybrid` — `rrf_score(...)` → `SqlPlan::HybridSearch` construction.
//! - `graph_score` — the `graph_score(...)` leg of a three-source `rrf_score`.
//! - `text_score` — `bm25_score(...)` columns attached to a text or scan plan.
//! - `timeseries_native` — sort keys over a native grouped timeseries scan.
//! - `vector_join` — `vector_distance ⋈ ARRAY_SLICE` fusion target detection.

mod aliases;
mod apply;
mod computed_alias;
mod distinct_order;
mod graph_score;
mod group_by_all;
mod group_keys;
mod hybrid;
mod positions;
mod projection;
mod star_columns;
mod text_score;
mod timeseries_native;
mod triggers;
mod vector_join;

pub(crate) use aliases::select_output_aliases;
pub(super) use apply::apply_order_by;
pub(crate) use computed_alias::sort_by_computed_expressions;
pub(super) use distinct_order::check_distinct_order_by;
pub(super) use group_by_all::expand_group_by_all;
pub(super) use group_keys::group_row_exprs;
pub(super) use positions::{
    ConstantKey, constant_key, resolve_order_positions, resolve_select_positions,
};
pub(super) use projection::try_hybrid_from_projection;
pub(super) use star_columns::{StarColumns, expand_grouped_stars};
