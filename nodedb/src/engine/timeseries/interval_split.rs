// SPDX-License-Identifier: BUSL-1.1

//! Split the rows of one memtable flush by partition interval.
//!
//! A flush writes one partition per interval its rows fall in. Every row of a
//! bucket lies in `[start, end)`. Rows keep their memtable order inside a
//! bucket. A bucket for an interval an earlier flush already sealed becomes a
//! new partition of that interval: a sealed partition is never rewritten.

use std::collections::BTreeMap;

use nodedb_types::timeseries::PartitionInterval;

use super::columnar_memtable::{Cells, ColumnData, ColumnarDrainResult, ColumnarFlushView};
use super::partition_registry::interval_bounds;

/// The rows of one flush that fall in one interval.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntervalBucket {
    /// Inclusive interval start, in milliseconds. `i64::MIN` for an interval
    /// that never splits.
    pub start: i64,
    /// Exclusive interval end, in milliseconds. `i64::MAX` for an interval
    /// that never splits.
    pub end: i64,
    /// Row indices into the flushed columns, ascending.
    pub rows: Vec<usize>,
}

impl IntervalBucket {
    /// The interval width in milliseconds a partition records, or `0` for an
    /// interval that never splits.
    pub fn interval_ms(&self) -> u64 {
        if self.start == i64::MIN || self.end == i64::MAX {
            return 0;
        }
        u64::try_from(self.end.saturating_sub(self.start)).unwrap_or(0)
    }
}

/// Group the rows of `view` by the interval of `interval` each time key falls
/// in, ordered by interval start. An interval that never splits, or a view
/// without a time column, yields one bucket holding every row.
pub fn split_by_interval(
    view: &ColumnarFlushView<'_>,
    interval: &PartitionInterval,
) -> Vec<IntervalBucket> {
    let every_row = || {
        vec![IntervalBucket {
            start: i64::MIN,
            end: i64::MAX,
            rows: (0..row_count(view)).collect(),
        }]
    };
    let Some(ColumnData::Timestamp(timestamps)) = view.columns.get(view.schema.timestamp_idx)
    else {
        return every_row();
    };
    let mut buckets: BTreeMap<(i64, i64), Vec<usize>> = BTreeMap::new();
    for (row, ts) in timestamps.values().iter().enumerate() {
        let Some(bounds) = interval_bounds(interval, *ts) else {
            return every_row();
        };
        buckets.entry(bounds).or_default().push(row);
    }
    buckets
        .into_iter()
        .map(|((start, end), rows)| IntervalBucket { start, end, rows })
        .collect()
}

/// A copy of the rows `bucket` names, as a drained payload the segment writer
/// and the continuous-aggregate fold both take.
pub fn gather_bucket(
    view: &ColumnarFlushView<'_>,
    bucket: &IntervalBucket,
) -> crate::Result<ColumnarDrainResult> {
    let columns = view
        .columns
        .iter()
        .map(|column| gather_column(column, &bucket.rows))
        .collect::<crate::Result<Vec<_>>>()?;
    let timestamps = match columns.get(view.schema.timestamp_idx) {
        Some(ColumnData::Timestamp(cells)) => cells.values(),
        _ => &[],
    };
    let min_ts = timestamps.iter().copied().min().unwrap_or(view.min_ts);
    let max_ts = timestamps.iter().copied().max().unwrap_or(view.max_ts);
    let max_system_ts = super::columnar_memtable::max_system_ts_of(view.schema, &columns);
    Ok(ColumnarDrainResult {
        columns,
        schema: view.schema.clone(),
        symbol_dicts: view.symbol_dicts.clone(),
        row_count: bucket.rows.len() as u64,
        min_ts,
        max_ts,
        max_system_ts,
        series_row_counts: std::collections::HashMap::new(),
    })
}

/// The number of rows the view holds: the length of its time column, or of
/// its first column when it has none.
fn row_count(view: &ColumnarFlushView<'_>) -> usize {
    view.columns
        .get(view.schema.timestamp_idx)
        .or_else(|| view.columns.first())
        .map_or(0, ColumnData::len)
}

/// The cells of `column` at `rows`, in order. A NULL cell stays NULL.
fn gather_column(column: &ColumnData, rows: &[usize]) -> crate::Result<ColumnData> {
    fn pick<T: Copy>(values: &[T], rows: &[usize]) -> crate::Result<Vec<T>> {
        rows.iter()
            .map(|&row| {
                values
                    .get(row)
                    .copied()
                    .ok_or_else(|| crate::Error::Internal {
                        detail: format!(
                            "flush split: row {row} is outside a column of {} rows",
                            values.len()
                        ),
                    })
            })
            .collect()
    }
    fn pick_cells<T: Copy + Default>(cells: &Cells<T>, rows: &[usize]) -> crate::Result<Cells<T>> {
        cells.pick(rows).ok_or_else(|| crate::Error::Internal {
            detail: format!(
                "flush split: a row is outside a column of {} rows",
                cells.len()
            ),
        })
    }
    Ok(match column {
        ColumnData::Timestamp(v) => ColumnData::Timestamp(pick_cells(v, rows)?),
        ColumnData::Float64(v) => ColumnData::Float64(pick_cells(v, rows)?),
        ColumnData::Int64(v) => ColumnData::Int64(pick_cells(v, rows)?),
        ColumnData::Symbol(v) => ColumnData::Symbol(pick(v, rows)?),
        ColumnData::DictEncoded {
            ids,
            dictionary,
            reverse,
            valid,
        } => ColumnData::DictEncoded {
            ids: pick(ids, rows)?,
            dictionary: dictionary.clone(),
            reverse: reverse.clone(),
            valid: pick(valid, rows)?,
        },
        ColumnData::Decimal(v) => ColumnData::Decimal(pick(v, rows)?),
        ColumnData::Uuid(v) => ColumnData::Uuid(pick(v, rows)?),
        ColumnData::Bool(v) => ColumnData::Bool(pick(v, rows)?),
    })
}

#[cfg(test)]
#[path = "interval_split_tests.rs"]
mod tests;
