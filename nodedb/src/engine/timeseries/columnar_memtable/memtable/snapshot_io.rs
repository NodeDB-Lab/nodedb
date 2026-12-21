// SPDX-License-Identifier: BUSL-1.1

//! Lossless snapshot export and import for a [`ColumnarMemtable`].

use std::collections::HashMap;

use nodedb_types::timeseries::{SeriesId, SymbolDictionary};

use super::super::snapshot::{MemtableSnapshot, column_to_snapshot, rebuild_columns};
use super::super::types::{ColumnarMemtableConfig, ColumnarSchema};
use super::table::ColumnarMemtable;

impl ColumnarMemtable {
    /// Restore the pre-transaction resident-byte accounting after replacing
    /// the memtable from a logical snapshot.
    ///
    /// A snapshot preserves values and dictionaries, but rebuilding its vectors
    /// intentionally does not preserve their spare capacity. Transaction undo
    /// retains the original governor reservation, so it must also reinstate the
    /// original reported footprint rather than silently undercounting it.
    pub(crate) fn restore_memory_bytes_for_undo(&mut self, memory_bytes: usize) {
        self.memory_bytes = memory_bytes;
    }

    /// Export a lossless snapshot (carries column types + symbol dicts). INFALLIBLE.
    pub fn export_snapshot(&self) -> MemtableSnapshot {
        let columns: Vec<_> = self.columns.iter().map(column_to_snapshot).collect();

        // Stable ordering for deterministic snapshots.
        let mut symbol_dicts: Vec<(usize, SymbolDictionary)> = self
            .symbol_dicts
            .iter()
            .map(|(&idx, dict)| (idx, dict.clone()))
            .collect();
        symbol_dicts.sort_by_key(|(idx, _)| *idx);

        let mut series_row_counts: Vec<(SeriesId, u64)> = self
            .series_row_counts
            .iter()
            .map(|(&k, &v)| (k, v))
            .collect();
        series_row_counts.sort_by_key(|(id, _)| *id);

        MemtableSnapshot {
            schema_columns: self.schema.columns.clone(),
            timestamp_idx: self.schema.timestamp_idx,
            columns,
            symbol_dicts,
            series_row_counts,
            row_count: self.row_count,
            min_ts: self.min_ts,
            max_ts: self.max_ts,
        }
    }

    /// Reconstruct a memtable from a snapshot. Returns a typed error on any
    /// schema/row-count mismatch.
    ///
    /// `config` is not carried in the snapshot — it is operator tuning, not
    /// data — so callers pass the live `ColumnarMemtableConfig::from_tuning`
    /// value. A memtable keeps its limits for its whole life, so restoring with
    /// compiled defaults would silently ignore the operator's configuration.
    pub fn from_snapshot(
        snap: MemtableSnapshot,
        config: ColumnarMemtableConfig,
    ) -> crate::Result<Self> {
        if snap.timestamp_idx >= snap.schema_columns.len() {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "snapshot timestamp_idx {} out of range for {} columns",
                    snap.timestamp_idx,
                    snap.schema_columns.len(),
                ),
            });
        }

        let columns = rebuild_columns(snap.columns, &snap.schema_columns, snap.row_count)?;
        let n = snap.schema_columns.len();
        // Codecs are ephemeral — not serialized; rebuild as Auto.
        let schema = ColumnarSchema {
            columns: snap.schema_columns,
            timestamp_idx: snap.timestamp_idx,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; n],
        };

        let symbol_dicts: HashMap<usize, SymbolDictionary> =
            snap.symbol_dicts.into_iter().collect();
        let series_row_counts: HashMap<SeriesId, u64> =
            snap.series_row_counts.into_iter().collect();
        let memory_bytes: usize = columns.iter().map(|c| c.memory_bytes()).sum::<usize>()
            + symbol_dicts.len() * 256
            + super::table::dictionary_string_bytes(&symbol_dicts);

        Ok(Self {
            schema,
            columns,
            series_row_counts,
            symbol_dicts,
            row_count: snap.row_count,
            memory_bytes,
            config,
            min_ts: snap.min_ts,
            max_ts: snap.max_ts,
        })
    }
}

#[cfg(test)]
#[path = "snapshot_io_tests.rs"]
mod tests;
