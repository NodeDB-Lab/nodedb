// SPDX-License-Identifier: BUSL-1.1

//! Aggregate plan conversion and projection/window helpers.
//!
//! Split by concern so each file stays under the project's hard size limit:
//! `plan` (the `convert_aggregate` entry point and its catalog and per-shard
//! lowering), `input_sourced` (aggregate over a materialized input: a join,
//! a derived table, a raw timeseries scan, a temporal scan), `spec` (aggregate-spec + collection/alias helpers and
//! join-side embedding), and `projection` (projection / computed-column /
//! window-function serialization).

mod cost;
mod input_sourced;
mod join_side;
mod plan;
mod projection;
mod spec;

pub(in crate::control::planner::sql_plan_convert) use join_side::{
    extract_collection_name, inline_join_side, join_side_collection, scan_qualifier,
};
pub(in crate::control::planner::sql_plan_convert) use plan::{
    ConvertAggregateParams, convert_aggregate,
};
pub(in crate::control::planner::sql_plan_convert) use projection::{
    collides_output_alias, extract_computed_columns, extract_join_projection_specs,
    extract_projection_names, has_star, keeps_source_key, serialize_column_map,
    serialize_join_computed_projection, serialize_recursive_columns, serialize_window_functions,
};
pub(in crate::control::planner::sql_plan_convert) use spec::agg_expr_to_pair;
