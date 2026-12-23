// SPDX-License-Identifier: BUSL-1.1

//! Rebuild a memtable's per-series row counts from the rows it holds.
//!
//! Every row stores its series id in `_ts_series`, so the recount reads it.
//! A schema without that column derives each row's key as ingest does
//! (`ilp_ingest::row_series_key`): the measurement and every non-NULL
//! `Symbol` cell the row stores. A `Text` field never joins the key. The
//! measurement is the one the known keys carry.

use std::collections::HashMap;

use nodedb_types::timeseries::{SeriesId, SeriesKey};

use super::super::types::{ColumnData, ColumnType, NULL_SYMBOL_ID};
use super::table::ColumnarMemtable;

impl ColumnarMemtable {
    /// The series this memtable counts rows for.
    pub fn series_ids(&self) -> Vec<SeriesId> {
        self.series_row_counts.keys().copied().collect()
    }

    /// Rebuild the per-series counts from the rows held now.
    ///
    /// `known` is each series the rows can belong to with its catalog key: the
    /// series this memtable counted before rows left it. It serves only a
    /// schema without `_ts_series`. A row whose key matches no known key
    /// counts under the id its key hashes to, so the number of series stays
    /// exact.
    pub fn recount_series(&mut self, known: &[(SeriesId, SeriesKey)]) {
        let mut counts: HashMap<SeriesId, u64> = HashMap::new();
        let rows = self.row_count as usize;
        if let Some(ColumnData::Int64(ids)) = self
            .schema
            .ts_series_idx()
            .and_then(|idx| self.columns.get(idx))
        {
            for &id in ids.values().iter().take(rows) {
                *counts
                    .entry(SeriesId::from_ne_bytes(id.to_ne_bytes()))
                    .or_insert(0) += 1;
            }
            self.series_row_counts = counts;
            return;
        }
        let symbol_columns: Vec<(usize, &str)> = self
            .schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, (_, ty))| *ty == ColumnType::Symbol)
            .map(|(index, (name, _))| (index, name.as_str()))
            .collect();
        let by_key: HashMap<&SeriesKey, SeriesId> =
            known.iter().map(|(id, key)| (key, *id)).collect();
        let metric = known.first().map_or("", |(_, key)| key.metric.as_str());
        for row in 0..rows {
            let tags: Vec<(String, String)> = symbol_columns
                .iter()
                .filter_map(|&(column, name)| {
                    self.tag_value(column, row)
                        .map(|value| (name.to_string(), value))
                })
                .collect();
            let key = SeriesKey::new(metric, tags);
            let id = by_key
                .get(&key)
                .copied()
                .unwrap_or_else(|| key.to_series_id(0));
            *counts.entry(id).or_insert(0) += 1;
        }
        self.series_row_counts = counts;
    }

    /// The tag value of `row` in symbol column `column`, or `None` for a null
    /// cell.
    fn tag_value(&self, column: usize, row: usize) -> Option<String> {
        match self.columns.get(column)? {
            ColumnData::Symbol(ids) => {
                let id = *ids.get(row)?;
                if id == NULL_SYMBOL_ID {
                    return None;
                }
                self.symbol_dicts.get(&column)?.get(id).map(str::to_string)
            }
            ColumnData::DictEncoded {
                ids,
                dictionary,
                valid,
                ..
            } => {
                if !valid.get(row).copied().unwrap_or(false) {
                    return None;
                }
                let id = usize::try_from(*ids.get(row)?).ok()?;
                dictionary.get(id).cloned()
            }
            ColumnData::Timestamp(_)
            | ColumnData::Float64(_)
            | ColumnData::Int64(_)
            | ColumnData::Decimal(_)
            | ColumnData::Uuid(_)
            | ColumnData::Bool(_) => None,
        }
    }
}

#[cfg(test)]
#[path = "series_recount_tests.rs"]
mod tests;
