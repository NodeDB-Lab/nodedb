// SPDX-License-Identifier: BUSL-1.1

//! Taking rows out of a [`ColumnarMemtable`]: flush view, drain, truncate.

use nodedb_types::timeseries::{SeriesId, SeriesKey, SymbolDictionary};

use super::super::types::{ColumnData, ColumnarDrainResult, ColumnarFlushView, max_system_ts_of};
use super::table::ColumnarMemtable;

impl ColumnarMemtable {
    /// Borrow this memtable's live rows as the payload a flush would write.
    ///
    /// The read-only half of a flush: a segment can be encoded and landed from
    /// this view, and only then does [`Self::drain`] take the rows out. Nothing
    /// leaves memory before it is durable, so a failed segment write leaves the
    /// memtable exactly as it was.
    pub fn flush_view(&self) -> ColumnarFlushView<'_> {
        ColumnarFlushView {
            columns: &self.columns,
            schema: &self.schema,
            symbol_dicts: &self.symbol_dicts,
            row_count: self.row_count,
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            max_system_ts: max_system_ts_of(&self.schema, &self.columns),
        }
    }

    /// Drain all data from the memtable, resetting it for reuse.
    ///
    /// Returns the column data, schema, symbol dicts, and stats.
    ///
    /// Callers that flush must write the segment from [`Self::flush_view`] FIRST
    /// and drain only once that write has committed — the rows here have no
    /// other copy but the WAL, and the checkpoint that calls the flush is what
    /// authorises deleting it.
    pub fn drain(&mut self) -> ColumnarDrainResult {
        let mut drained_columns = Vec::with_capacity(self.columns.len());
        for (col, (_, schema_type)) in self.columns.iter_mut().zip(self.schema.columns.iter()) {
            // DictEncoded columns are drained by swapping in a fresh Symbol
            // placeholder. The flusher converts Symbol → DictEncoded during
            // segment encoding once it has enough cardinality data.
            let mut empty = ColumnData::new(*schema_type);
            std::mem::swap(col, &mut empty);
            drained_columns.push(empty);
        }

        let drained_dicts = std::mem::take(&mut self.symbol_dicts);
        // Reinitialize symbol dicts.
        for (i, (_, ty)) in self.schema.columns.iter().enumerate() {
            if ty.is_dictionary() {
                self.symbol_dicts.insert(i, SymbolDictionary::new());
            }
        }

        // Scan `_ts_system` column (if present) for retention's system-time axis.
        let max_system_ts = max_system_ts_of(&self.schema, &drained_columns);

        let result = ColumnarDrainResult {
            columns: drained_columns,
            schema: self.schema.clone(),
            symbol_dicts: drained_dicts,
            row_count: self.row_count,
            min_ts: self.min_ts,
            max_ts: self.max_ts,
            max_system_ts,
            series_row_counts: std::mem::take(&mut self.series_row_counts),
        };

        self.row_count = 0;
        self.memory_bytes = 0;
        self.min_ts = i64::MAX;
        self.max_ts = i64::MIN;

        result
    }

    /// Truncate this memtable back to its first `n` rows.
    ///
    /// Every column is truncated. Time range, memory and the per-series
    /// counts are recomputed from the rows that stay. `known` is each series
    /// the memtable counted with its catalog key: a row's series is derived
    /// from its tags as ingest derives it ([`Self::recount_series`]).
    pub fn truncate_to(&mut self, n: u64, known: &[(SeriesId, SeriesKey)]) {
        if n >= self.row_count {
            return;
        }
        let n_usize = n as usize;
        let ts_idx = self.schema.timestamp_idx;
        for col in &mut self.columns {
            col.truncate_rows(n_usize);
        }
        self.row_count = n;
        // Recompute ts range from surviving timestamps.
        if n == 0 {
            self.min_ts = i64::MAX;
            self.max_ts = i64::MIN;
        } else if let Some(ColumnData::Timestamp(ts)) = self.columns.get(ts_idx) {
            self.min_ts = ts.iter().flatten().min().unwrap_or(i64::MAX);
            self.max_ts = ts.iter().flatten().max().unwrap_or(i64::MIN);
        }
        // Recompute memory_bytes estimate by re-summing column capacities.
        self.memory_bytes = self
            .columns
            .iter()
            .map(ColumnData::memory_bytes)
            .sum::<usize>()
            + super::table::dictionary_string_bytes(&self.symbol_dicts);
        self.recount_series(known);
    }

    /// Remove the first `n` rows, the rows a committed flush holds, and keep
    /// the rows ingested after it.
    ///
    /// Time range, memory and the per-series counts are recomputed from the
    /// rows that stay. `known` is each series the memtable counted with its
    /// catalog key: a row's series is derived from its tags as ingest derives
    /// it ([`Self::recount_series`]).
    pub fn drain_front(&mut self, n: u64, known: &[(SeriesId, SeriesKey)]) {
        if n >= self.row_count {
            self.drain();
            return;
        }
        let n_usize = n as usize;
        for col in &mut self.columns {
            col.drop_front_rows(n_usize);
        }
        self.row_count -= n;
        let ts_idx = self.schema.timestamp_idx;
        if let Some(ColumnData::Timestamp(ts)) = self.columns.get(ts_idx) {
            self.min_ts = ts.iter().flatten().min().unwrap_or(i64::MAX);
            self.max_ts = ts.iter().flatten().max().unwrap_or(i64::MIN);
        }
        self.memory_bytes = self
            .columns
            .iter()
            .map(ColumnData::memory_bytes)
            .sum::<usize>()
            + super::table::dictionary_string_bytes(&self.symbol_dicts);
        self.recount_series(known);
    }
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
