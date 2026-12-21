// SPDX-License-Identifier: BUSL-1.1

//! Projections: alternate sort orders for timeseries partitions.
//!
//! Stores data sorted by both `(timestamp, host)` (default — time-range queries)
//! and `(host, timestamp)` (tag-first — "show me all data for host X" queries).
//! The query planner picks the optimal ordering based on WHERE predicates.
//!
//! The secondary projection is stored as an additional set of column files
//! per partition, with a `.proj` suffix. Read-only — built at flush time.

use super::columnar_memtable::{ColumnData, ColumnarDrainResult, ColumnarSchema};

/// A projection definition: column order for sorting.
#[derive(Debug, Clone)]
pub struct ProjectionDef {
    /// Name of this projection (e.g., "by_host").
    pub name: String,
    /// Column indices for sort order (primary, secondary, ...).
    pub sort_columns: Vec<usize>,
    /// Whether each sort column is ascending.
    pub ascending: Vec<bool>,
}

/// Sort indices for a projection.
///
/// Returns a permutation vector: `result[i]` is the original row index
/// that should appear at position `i` in the sorted output.
pub fn compute_sort_order(
    drain: &ColumnarDrainResult,
    sort_columns: &[usize],
    ascending: &[bool],
) -> Vec<usize> {
    let row_count = drain.row_count as usize;
    let mut indices: Vec<usize> = (0..row_count).collect();

    indices.sort_by(|&a, &b| {
        for (i, &col_idx) in sort_columns.iter().enumerate() {
            let asc = ascending.get(i).copied().unwrap_or(true);
            let ord = compare_column_values(&drain.columns[col_idx], a, b);
            let ord = if asc { ord } else { ord.reverse() };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });

    indices
}

/// Apply a permutation to reorder column data.
pub fn apply_permutation(data: &ColumnData, perm: &[usize]) -> ColumnData {
    match data {
        ColumnData::Timestamp(v) => ColumnData::Timestamp(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::Float64(v) => ColumnData::Float64(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::Int64(v) => ColumnData::Int64(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::Symbol(v) => ColumnData::Symbol(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::DictEncoded {
            ids,
            dictionary,
            reverse,
            valid,
        } => ColumnData::DictEncoded {
            ids: perm.iter().map(|&i| ids[i]).collect(),
            dictionary: dictionary.clone(),
            reverse: reverse.clone(),
            valid: perm.iter().map(|&i| valid[i]).collect(),
        },
        ColumnData::Decimal(v) => ColumnData::Decimal(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::Uuid(v) => ColumnData::Uuid(perm.iter().map(|&i| v[i]).collect()),
        ColumnData::Bool(v) => ColumnData::Bool(perm.iter().map(|&i| v[i]).collect()),
    }
}

/// Compare two rows by a single column's values.
fn compare_column_values(col: &ColumnData, a: usize, b: usize) -> std::cmp::Ordering {
    match col {
        ColumnData::Timestamp(v) => v[a].cmp(&v[b]),
        ColumnData::Float64(v) => v[a].partial_cmp(&v[b]).unwrap_or(std::cmp::Ordering::Equal),
        ColumnData::Int64(v) => v[a].cmp(&v[b]),
        ColumnData::Symbol(v) => v[a].cmp(&v[b]),
        // Compare dict-encoded rows by their string IDs (lexicographic by ID, not string value).
        ColumnData::DictEncoded { ids, .. } => ids[a].cmp(&ids[b]),
        // `None` (NULL) orders first, as `Option` orders.
        ColumnData::Decimal(v) => v[a].cmp(&v[b]),
        ColumnData::Uuid(v) => v[a].cmp(&v[b]),
        ColumnData::Bool(v) => v[a].cmp(&v[b]),
    }
}

/// Check if a query should use a tag-first projection.
///
/// Returns true if the query has an equality predicate on a tag column
/// but a wide time range (suggesting tag-first ordering is better).
pub fn should_use_tag_projection(
    _schema: &ColumnarSchema,
    tag_predicates: &[(usize, u32)], // (column_idx, symbol_id) equality predicates
    time_selectivity: f64,           // fraction of time range that matches (0.0 to 1.0)
) -> bool {
    if tag_predicates.is_empty() {
        return false; // No tag filter → time-first is always better.
    }

    // Heuristic: use tag-first if time selectivity > 50% (wide time range)
    // and there's at least one tag equality predicate.
    time_selectivity > 0.5
}

#[cfg(test)]
#[path = "projection_tests.rs"]
mod tests;
