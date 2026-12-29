// SPDX-License-Identifier: BUSL-1.1

//! Scan and search plan conversions (read-only query paths).
//!
//! Split by concern so each file stays under the project's hard size limit.

mod core;
mod join;
mod join_cost;
mod join_side;
mod range;
mod recursive;
mod row_tail;
mod scan_leaf;
mod search;
mod search_scope;
mod spatial;
mod text_score_bound;
mod text_search;
mod timeseries;

pub(in crate::control::planner::sql_plan_convert) use core::{
    DocumentIndexLookupArgs, convert_document_index_lookup, convert_point_get, convert_scan,
    is_provider_relation,
};
pub(in crate::control::planner::sql_plan_convert) use join::convert_join;
pub(in crate::control::planner::sql_plan_convert) use range::convert_document_index_range;
pub(in crate::control::planner::sql_plan_convert) use recursive::{
    convert_recursive_scan, convert_recursive_value,
};
pub(in crate::control::planner::sql_plan_convert) use search::{
    convert_hybrid_search, convert_hybrid_search_triple, convert_sparse_search,
    convert_vector_search,
};
pub(in crate::control::planner::sql_plan_convert) use search_scope::search_system_time;
pub(in crate::control::planner::sql_plan_convert) use spatial::convert_spatial_scan;
pub(in crate::control::planner::sql_plan_convert) use text_score_bound::{
    TextBodyTail, bound_text_body,
};
pub(in crate::control::planner::sql_plan_convert) use text_search::convert_text_search;
pub(in crate::control::planner::sql_plan_convert) use timeseries::{
    convert_timeseries_ingest, convert_timeseries_scan,
};
