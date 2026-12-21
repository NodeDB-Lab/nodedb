// SPDX-License-Identifier: BUSL-1.1

//! Pure `SortedIndexDef` construction for `RegisterSortedIndex`, shared by
//! the autocommit handler (`sorted.rs`) and WAL replay
//! (`wal_replay_kv_sorted_index.rs`), so a live registration and its durable
//! replay are always built by the exact same code — mirrors the
//! `merge_field_updates` / `compute_transfer` splits for `FieldSet` /
//! `Transfer`.

use crate::bridge::envelope::ErrorCode;
use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
use crate::engine::kv::sorted_index::manager::SortedIndexDef;
use crate::engine::kv::sorted_index::window::WindowConfig;

/// Raw fields needed to build a [`SortedIndexDef`], bundled so
/// [`build_sorted_index_def`] stays under the `too_many_arguments` clippy
/// threshold.
pub(in crate::data::executor) struct BuildSortedIndexDefParams<'a> {
    pub collection: &'a str,
    pub index_name: &'a str,
    pub sort_columns: &'a [(String, String)],
    pub key_column: &'a str,
    pub window_type: &'a str,
    pub window_timestamp_column: &'a str,
    pub window_start_ms: u64,
    pub window_end_ms: u64,
}

/// Build a [`SortedIndexDef`] from the raw `RegisterSortedIndex` fields,
/// validating that a windowed index's timestamp column is included in its
/// sort columns. That failure is a permanent client error; never panics.
pub(in crate::data::executor) fn build_sorted_index_def(
    params: BuildSortedIndexDefParams<'_>,
) -> Result<SortedIndexDef, ErrorCode> {
    let BuildSortedIndexDefParams {
        collection,
        index_name,
        sort_columns,
        key_column,
        window_type,
        window_timestamp_column,
        window_start_ms,
        window_end_ms,
    } = params;

    let columns: Vec<SortColumn> = sort_columns
        .iter()
        .map(|(name, dir)| SortColumn {
            name: name.clone(),
            direction: if dir.eq_ignore_ascii_case("DESC") {
                SortDirection::Desc
            } else {
                SortDirection::Asc
            },
        })
        .collect();

    let window = match window_type.to_uppercase().as_str() {
        "DAILY" => WindowConfig::daily(window_timestamp_column),
        "WEEKLY" => WindowConfig::weekly(window_timestamp_column),
        "MONTHLY" => WindowConfig::monthly(window_timestamp_column),
        "CUSTOM" => WindowConfig::custom(window_timestamp_column, window_start_ms, window_end_ms),
        _ => WindowConfig::none(),
    };

    let encoder = SortKeyEncoder::new(columns);

    // Validate: if windowed, the timestamp column must be in the sort key columns.
    if !window.is_unwindowed() {
        let ts_col = &window.timestamp_column;
        let has_ts = encoder.columns().iter().any(|c| c.name == *ts_col);
        if !has_ts {
            return Err(ErrorCode::RejectedPrevalidation {
                reason: format!(
                    "WINDOW timestamp column '{ts_col}' must be one of the sort columns"
                ),
            });
        }
    }

    Ok(SortedIndexDef {
        name: index_name.to_string(),
        collection: collection.to_string(),
        key_column: key_column.to_string(),
        encoder,
        window,
    })
}

#[cfg(test)]
#[path = "sorted_index_compute_tests.rs"]
mod tests;
