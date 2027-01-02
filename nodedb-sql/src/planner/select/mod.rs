// SPDX-License-Identifier: Apache-2.0

//! SELECT query planning: FROM → WHERE → GROUP BY → HAVING → SELECT → ORDER BY → LIMIT.
//!
//! This is the main entry point for SELECT statement conversion. It detects
//! search patterns (vector, text, hybrid, spatial) directly from the AST
//! instead of reverse-engineering an optimizer's output.

mod aggregate_placement;
mod array_cell_geom;
mod array_from;
mod body_names;
mod column_list_rename;
mod comma_from;
mod constant_select;
mod cte_catalog;
mod derived_from;
mod derived_output;

mod distinct_on_scan;
mod entry;
mod entry_ann;
mod fts_prefix;
mod grouped_distinct;
mod grouped_scalars;
mod grouped_windows;
pub mod helpers;
mod joined_windows;
mod limit;
mod order_by;
mod post_process;
mod query_tail;
mod relation_leaf;

mod select_into;
mod select_stmt;
mod set_tail;
mod subquery_wrap;
mod text_call;
mod text_options;
pub(crate) mod vector_metric;
mod where_search;
mod where_search_plans;
mod where_type;
mod window_placement;

pub(crate) use body_names::emits_merged_star;
pub(crate) use cte_catalog::CteCatalog;
pub(crate) use derived_output::{body_under_column_list, named_rows, rekey_join_output};
pub use derived_output::{named_rows_body, side_star_body, side_star_entries, with_side_stars};
pub(crate) use entry::plan_nested_arm;
pub use entry::{plan_query, plan_statement_query};
pub(crate) use grouped_scalars::{GroupedScalars, plan_grouped_scalars};
pub(crate) use helpers::convert_where_to_filters_with_catalog;
pub use helpers::{
    convert_projection, convert_where_to_filters, extract_float, extract_func_args,
    extract_string_literal, qualified_name,
};
pub(crate) use order_by::{select_output_aliases, sort_by_computed_expressions};
pub(crate) use post_process::body_projection_mut;
pub(crate) use query_tail::row_bounds;
pub(crate) use select_stmt::{has_aggregation, with_projection};
pub use set_tail::bind_set_tail_keys;
pub(crate) use subquery_wrap::{split_scalar_reading_filters, wrap_subquery_joins_filtered};
