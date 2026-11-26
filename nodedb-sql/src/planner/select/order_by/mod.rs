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
//! - `positions` — `ORDER BY 2` rewritten to the SELECT item it names.
//! - `computed_alias` — a sort key on a computed alias sorts by its expression.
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
mod graph_score;
mod group_keys;
mod hybrid;
mod positions;
mod projection;
mod text_score;
mod timeseries_native;
mod triggers;
mod vector_join;

pub(crate) use aliases::select_output_aliases;
pub(super) use apply::apply_order_by;
pub(crate) use computed_alias::sort_by_computed_expressions;
pub(super) use group_keys::group_row_exprs;
pub(super) use positions::{resolve_distinct_on_positions, resolve_order_positions};
pub(super) use projection::try_hybrid_from_projection;
