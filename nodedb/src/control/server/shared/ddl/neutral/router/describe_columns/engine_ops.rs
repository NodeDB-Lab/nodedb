// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_engine_ops.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{
    chunk_text, continuous_agg, estimate_count, explain_tiers, kv_atomic, kv_sorted_index,
    last_value, materialized_view, rate_gate, retention_policy, show_changes, weighted_pick,
};
use super::super::string_engine_ops::is_sorted_index_range;

pub(super) fn describe(sql: &str, upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("SELECT * FROM WEIGHTED_PICK(")
        || upper.starts_with("SELECT * FROM WEIGHTED_PICK (")
    {
        return Some(weighted_pick::WEIGHTED_PICK_COLUMNS);
    }
    if upper.starts_with("SELECT RATE_CHECK(") || upper.starts_with("SELECT RATE_CHECK (") {
        return Some(rate_gate::RATE_CHECK_COLUMNS);
    }
    if upper.starts_with("SELECT RATE_REMAINING(") || upper.starts_with("SELECT RATE_REMAINING (") {
        return Some(rate_gate::RATE_REMAINING_COLUMNS);
    }
    if upper.starts_with("SELECT RATE_RESET(") || upper.starts_with("SELECT RATE_RESET (") {
        return Some(rate_gate::RATE_RESET_COLUMNS);
    }
    if upper.starts_with("SELECT RANK(") || upper.starts_with("SELECT RANK (") {
        return Some(kv_sorted_index::RANK_COLUMNS);
    }
    if upper.starts_with("SELECT TOPK(")
        || upper.starts_with("SELECT TOPK (")
        || upper.starts_with("SELECT * FROM TOPK(")
        || upper.starts_with("SELECT * FROM TOPK (")
    {
        return Some(kv_sorted_index::RANKED_KEYS_COLUMNS);
    }
    if upper.starts_with("SELECT SORTED_COUNT(") || upper.starts_with("SELECT SORTED_COUNT (") {
        return Some(kv_sorted_index::SORTED_COUNT_COLUMNS);
    }
    if upper.starts_with("SELECT TRANSFER(") || upper.starts_with("SELECT TRANSFER (") {
        return Some(kv_atomic::TRANSFER_COLUMNS);
    }
    if is_sorted_index_range(sql) {
        return Some(kv_sorted_index::RANKED_KEYS_COLUMNS);
    }
    if upper.starts_with("SELECT KV_INCR(") || upper.starts_with("SELECT KV_INCR (") {
        return Some(kv_atomic::KV_INCR_COLUMNS);
    }
    if upper.starts_with("SELECT KV_DECR(") || upper.starts_with("SELECT KV_DECR (") {
        return Some(kv_atomic::KV_DECR_COLUMNS);
    }
    if upper.starts_with("SELECT KV_INCR_FLOAT(") || upper.starts_with("SELECT KV_INCR_FLOAT (") {
        return Some(kv_atomic::KV_INCR_FLOAT_COLUMNS);
    }
    if upper.starts_with("SELECT KV_CAS(") || upper.starts_with("SELECT KV_CAS (") {
        return Some(kv_atomic::KV_CAS_COLUMNS);
    }
    if upper.starts_with("SELECT KV_GETSET(") || upper.starts_with("SELECT KV_GETSET (") {
        return Some(kv_atomic::KV_GETSET_COLUMNS);
    }
    if upper.starts_with("SELECT LAST_VALUES(") {
        return Some(last_value::LAST_VALUES_COLUMNS);
    }
    if upper.starts_with("SELECT LAST_VALUE(") {
        return Some(last_value::LAST_VALUE_COLUMNS);
    }
    if upper.starts_with("SHOW MATERIALIZED VIEW") {
        return Some(materialized_view::SHOW_MATERIALIZED_VIEWS_COLUMNS);
    }
    if upper.starts_with("SHOW CONTINUOUS AGGREGATE") {
        return Some(continuous_agg::SHOW_CONTINUOUS_AGGREGATES_COLUMNS);
    }
    if upper.starts_with("SHOW RETENTION POLIC") {
        return Some(retention_policy::SHOW_RETENTION_POLICY_COLUMNS);
    }
    if upper.starts_with("SELECT * FROM NDB_CHUNK_TEXT(")
        || upper.starts_with("SELECT * FROM NDB_CHUNK_TEXT (")
        || upper.starts_with("SELECT NDB_CHUNK_TEXT(")
        || upper.starts_with("SELECT NDB_CHUNK_TEXT (")
    {
        return Some(chunk_text::EXECUTE_CHUNK_TEXT_COLUMNS);
    }
    if upper.starts_with("SHOW CHANGES ") {
        return Some(show_changes::SHOW_CHANGES_COLUMNS);
    }
    if upper.starts_with("SELECT ESTIMATE_COUNT(") || upper.starts_with("SELECT ESTIMATE_COUNT (") {
        return Some(estimate_count::ESTIMATE_COUNT_COLUMNS);
    }
    if upper.starts_with("EXPLAIN TIERS ") {
        return Some(explain_tiers::EXPLAIN_TIERS_COLUMNS);
    }
    None
}
