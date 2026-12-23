// SPDX-License-Identifier: BUSL-1.1

//! Row ingest into a [`ColumnarMemtable`].

use nodedb_types::timeseries::{IngestResult, SeriesId};

use super::super::types::{ColumnData, ColumnType, ColumnValue, NULL_SYMBOL_ID};
use super::table::ColumnarMemtable;

impl ColumnarMemtable {
    /// Ingest a row with explicit column values.
    ///
    /// `values` must match the schema length. Tag string values are resolved
    /// to symbol IDs via the per-column dictionary.
    ///
    /// ## Why this does NOT enforce `hard_memory_limit`
    ///
    /// Every row reaching here belongs to a WAL record that has ALREADY
    /// COMMITTED, so refusing it is not backpressure — it is silent loss of a
    /// durable write. A refusal rescued by flushing and re-ingesting
    /// mid-record stamps the flushed partition with the PREVIOUS record's LSN
    /// while it holds part of the current one; replay, gated on that stamp,
    /// re-appends the whole record on top.
    ///
    /// The ceiling lives at the record boundary instead (the ingest handler's
    /// admission gate flushes BEFORE a record when the memtable is at or over
    /// it), so a flush always lands on a whole-record prefix and the
    /// partition's stamp is true of every row in it. Errors returned here are
    /// therefore genuine per-row data faults — bad arity, type mismatch,
    /// exhausted tag dictionary — never "come back later".
    pub fn ingest_row(
        &mut self,
        series_id: SeriesId,
        values: &[ColumnValue],
    ) -> crate::Result<IngestResult> {
        let col_types: Vec<(String, ColumnType)> = self.schema.columns.clone();

        if values.len() != col_types.len() {
            return Err(crate::Error::BadRequest {
                detail: format!("expected {} columns, got {}", col_types.len(), values.len()),
            });
        }

        let mut ts = 0i64;
        let mut row_bytes = 0usize;
        let max_card = self.config.max_tag_cardinality;

        for (i, (val, (col_name, col_type))) in values.iter().zip(col_types.iter()).enumerate() {
            match (val, col_type) {
                (ColumnValue::Timestamp(t), ColumnType::Timestamp(_)) => {
                    if let ColumnData::Timestamp(ref mut v) = self.columns[i] {
                        v.push(Some(*t));
                    }
                    // Partition bounds follow the designated time column only.
                    if i == self.schema.timestamp_idx {
                        ts = *t;
                    }
                    row_bytes += 8;
                }
                (ColumnValue::Float64(f), ColumnType::Float64) => {
                    if let ColumnData::Float64(ref mut v) = self.columns[i] {
                        v.push(Some(*f));
                    }
                    row_bytes += 8;
                }
                // `_ts_series` stores the row's series id, whatever value
                // the row named: the id is the catalog's, never the line's.
                (_, ColumnType::Int64)
                    if col_name.as_str() == nodedb_types::columnar::schema::TS_SERIES =>
                {
                    if let ColumnData::Int64(ref mut v) = self.columns[i] {
                        v.push(Some(i64::from_ne_bytes(series_id.to_ne_bytes())));
                    }
                    row_bytes += 8;
                }
                (ColumnValue::Int64(n), ColumnType::Int64) => {
                    if let ColumnData::Int64(ref mut v) = self.columns[i] {
                        v.push(Some(*n));
                    }
                    row_bytes += 8;
                }
                (ColumnValue::Symbol(s), ColumnType::Symbol | ColumnType::Text) => {
                    // A tag column is held to the cardinality cap. A text
                    // field is not: its cap is the dictionary id space, which
                    // stops short of the NULL id.
                    let cap = if *col_type == ColumnType::Symbol {
                        max_card
                    } else {
                        NULL_SYMBOL_ID
                    };
                    let dict =
                        self.symbol_dicts
                            .get_mut(&i)
                            .ok_or_else(|| crate::Error::BadRequest {
                                detail: format!(
                                    "internal error: symbol dict missing for column {i}"
                                ),
                            })?;
                    let known = dict.len();
                    match dict.resolve(s, cap) {
                        Some(sym_id) => {
                            if let ColumnData::Symbol(ref mut v) = self.columns[i] {
                                v.push(sym_id);
                            }
                            // A new dictionary entry holds the string's bytes.
                            if dict.len() > known {
                                row_bytes += s.len();
                            }
                        }
                        None => {
                            self.rollback_partial_row(i);
                            let limit = if *col_type == ColumnType::Symbol {
                                "tag cardinality"
                            } else {
                                "text dictionary"
                            };
                            return Err(crate::Error::BadRequest {
                                detail: format!(
                                    "{limit} limit ({cap}) exceeded for column '{col_name}'"
                                ),
                            });
                        }
                    }
                    row_bytes += 4;
                }
                // A NULL symbol takes no dictionary entry.
                (ColumnValue::Null, ColumnType::Symbol | ColumnType::Text) => {
                    if let ColumnData::Symbol(ref mut v) = self.columns[i] {
                        v.push(NULL_SYMBOL_ID);
                    }
                    row_bytes += 4;
                }
                // Every row has a time: only the designated time column
                // refuses NULL.
                (ColumnValue::Null, ColumnType::Timestamp(_)) if i == self.schema.timestamp_idx => {
                    self.rollback_partial_row(i);
                    return Err(crate::Error::BadRequest {
                        detail: format!(
                            "time column '{col_name}' got NULL; give the row a time value"
                        ),
                    });
                }
                // A NULL number cell holds its value slot and a NULL flag.
                (ColumnValue::Null, ColumnType::Timestamp(_) | ColumnType::Int64) => {
                    if let ColumnData::Timestamp(ref mut v) | ColumnData::Int64(ref mut v) =
                        self.columns[i]
                    {
                        v.push(None);
                    }
                    row_bytes += 9;
                }
                (ColumnValue::Null, ColumnType::Float64) => {
                    if let ColumnData::Float64(ref mut v) = self.columns[i] {
                        v.push(None);
                    }
                    row_bytes += 9;
                }
                (ColumnValue::Decimal(bytes), ColumnType::Decimal(_)) => {
                    if let ColumnData::Decimal(ref mut v) = self.columns[i] {
                        v.push(Some(rust_decimal::Decimal::deserialize(*bytes)));
                    }
                    row_bytes += 16;
                }
                (ColumnValue::Uuid(bytes), ColumnType::Uuid) => {
                    if let ColumnData::Uuid(ref mut v) = self.columns[i] {
                        v.push(Some(*bytes));
                    }
                    row_bytes += 16;
                }
                (ColumnValue::Bool(b), ColumnType::Bool) => {
                    if let ColumnData::Bool(ref mut v) = self.columns[i] {
                        v.push(Some(*b));
                    }
                    row_bytes += 1;
                }
                (ColumnValue::Null, ColumnType::Decimal(_)) => {
                    if let ColumnData::Decimal(ref mut v) = self.columns[i] {
                        v.push(None);
                    }
                    row_bytes += 16;
                }
                (ColumnValue::Null, ColumnType::Uuid) => {
                    if let ColumnData::Uuid(ref mut v) = self.columns[i] {
                        v.push(None);
                    }
                    row_bytes += 16;
                }
                (ColumnValue::Null, ColumnType::Bool) => {
                    if let ColumnData::Bool(ref mut v) = self.columns[i] {
                        v.push(None);
                    }
                    row_bytes += 1;
                }
                _ => {
                    self.rollback_partial_row(i);
                    return Err(crate::Error::BadRequest {
                        detail: format!("type mismatch at column {i}: expected {col_type:?}"),
                    });
                }
            }
        }

        self.update_stats(series_id, ts, row_bytes);
        Ok(self.check_flush_state())
    }

    /// Roll back a partially written row (called on error during `ingest_row`).
    fn rollback_partial_row(&mut self, columns_written: usize) {
        for col in self.columns.iter_mut().take(columns_written) {
            col.pop_row();
        }
    }

    fn update_stats(&mut self, series_id: SeriesId, ts: i64, row_bytes: usize) {
        *self.series_row_counts.entry(series_id).or_insert(0) += 1;
        self.row_count += 1;
        self.memory_bytes += row_bytes;
        if ts < self.min_ts {
            self.min_ts = ts;
        }
        if ts > self.max_ts {
            self.max_ts = ts;
        }
    }

    fn check_flush_state(&self) -> IngestResult {
        if self.memory_bytes >= self.config.max_memory_bytes {
            IngestResult::FlushNeeded
        } else {
            IngestResult::Ok
        }
    }
}

#[cfg(test)]
#[path = "ingest_tests.rs"]
mod tests;
