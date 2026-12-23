// SPDX-License-Identifier: BUSL-1.1

//! ILP → columnar memtable ingestion bridge.
//!
//! Accumulates parsed ILP lines into batches and flushes them to the
//! columnar memtable. Schema inference / evolution lives in the sibling
//! `ilp_schema` module.

use super::columnar_memtable::{ColumnType, ColumnValue, ColumnarMemtable};
use super::declared_cell::{DeclaredCellError, declared_cell, field_kind};
use super::ilp::{FieldValue, IlpLine};
use super::ilp_fields::{
    find_field_f64, find_field_i64, find_field_ms, find_field_str, find_field_timestamp_ms,
    timestamp_ms,
};
use super::resolved_ingest::absent_value;
use nodedb_types::DatabaseId;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::timeseries::{IngestResult, SeriesCatalog};

pub(crate) use super::ilp_fields::find_field_str_ref;
pub use super::ilp_fields::line_system_ordinal;
pub use super::ilp_schema::{
    ensure_bitemporal_columns, ensure_system_column, evolve_schema, infer_schema, new_columns,
};
pub use super::series_key::{resolve_series, row_series_key};

/// The system-time stamp every row of one ingest batch stores.
///
/// `system_ordinal` fills `_ts_system` and is always engine-assigned. On a
/// bitemporal collection the valid-time pair comes from the line's
/// `_ts_valid_from` / `_ts_valid_until` fields, or defaults to the open
/// interval. The temporal gate refuses a line that names `_ts_system` or
/// a bound that is not an integer before any line reaches here.
#[derive(Clone, Copy)]
pub struct RowStamp {
    /// The system-time ordinal of the batch.
    pub system_ordinal: i64,
    /// Whether the collection is `bitemporal=true`, so the valid-time
    /// columns take their open-interval defaults.
    pub bitemporal: bool,
}

/// What an ILP batch ingest produced.
///
/// The row indices are reported alongside the counts, not derived from them,
/// because only this loop knows which lines actually landed: a rejected line
/// advances `rejected` and appends nothing, so position in the input is not
/// position in the memtable.
pub struct IngestBatchOutcome {
    pub accepted: usize,
    pub rejected: usize,
    /// Why the FIRST rejected row was rejected. Kept so a caller that cannot
    /// tolerate a partial batch can say what went wrong rather than only how
    /// many rows vanished.
    pub first_rejection: Option<String>,
    /// Memtable row index of each accepted row, in insert order. Empty unless
    /// the caller asked for it — a large batch would otherwise pay a `usize`
    /// per row for something almost every ingest discards.
    pub accepted_row_indices: Vec<usize>,
    /// Input line index of each accepted row, index-aligned with
    /// `accepted_row_indices`. Empty under the same condition.
    pub accepted_line_indices: Vec<usize>,
}

/// Inputs to [`ingest_batch_with_lvc`].
pub struct IngestBatchArgs<'a, 'l> {
    pub memtable: &'a mut ColumnarMemtable,
    /// The database the batch's collection lives in. A line's measurement is
    /// resolved in it.
    pub database_id: DatabaseId,
    pub lines: &'a [IlpLine<'l>],
    pub catalog: &'a mut SeriesCatalog,
    pub default_timestamp_ms: i64,
    pub lvc: Option<&'a mut super::last_value_cache::LastValueCache>,
    /// The batch's system-time stamp. `None` stores `_ts_system` from the
    /// line's own fields, as any other column.
    pub stamp: Option<RowStamp>,
    /// Record where each accepted row landed, so the caller can read those
    /// exact rows back through the ordinary scan projection.
    pub collect_row_indices: bool,
}

/// Ingest a batch of parsed ILP lines into a columnar memtable.
///
/// The memtable's schema must already be set. Tag/field values are mapped
/// to the schema's column order.
///
/// Returns (accepted_count, rejected_count).
pub fn ingest_batch(
    memtable: &mut ColumnarMemtable,
    database_id: DatabaseId,
    lines: &[IlpLine<'_>],
    catalog: &mut SeriesCatalog,
    default_timestamp_ms: i64,
) -> (usize, usize) {
    let outcome = ingest_batch_with_lvc(IngestBatchArgs {
        memtable,
        database_id,
        lines,
        catalog,
        default_timestamp_ms,
        lvc: None,
        stamp: None,
        collect_row_indices: false,
    });
    (outcome.accepted, outcome.rejected)
}

/// Ingest a batch of ILP lines with optional last-value cache update.
///
/// When `stamp` is `Some`, every row stores its `system_ordinal` in the
/// `_ts_system` column. On a bitemporal stamp `_ts_valid_from` /
/// `_ts_valid_until` come from the line's field set when present, and
/// default to the open interval `[i64::MIN, i64::MAX)`.
pub fn ingest_batch_with_lvc(args: IngestBatchArgs<'_, '_>) -> IngestBatchOutcome {
    let IngestBatchArgs {
        memtable,
        database_id,
        lines,
        catalog,
        default_timestamp_ms,
        mut lvc,
        stamp,
        collect_row_indices,
    } = args;
    let schema = memtable.schema().clone();
    let mut accepted = 0;
    let mut rejected = 0;
    let mut first_rejection: Option<String> = None;
    let mut accepted_row_indices: Vec<usize> = Vec::new();
    let mut accepted_line_indices: Vec<usize> = Vec::new();

    for (line_index, line) in lines.iter().enumerate() {
        // A value of another type than its column is refused whole: storing
        // it loses the value.
        if let Some(conflict) = line_type_conflict(&schema, line) {
            rejected += 1;
            first_rejection.get_or_insert(conflict);
            continue;
        }
        let (ts_ms, values) = match line_row(&schema, line, default_timestamp_ms, stamp) {
            Ok(row) => row,
            Err(error) => {
                rejected += 1;
                first_rejection.get_or_insert_with(|| error.to_string());
                continue;
            }
        };
        // A measurement without its database's form names no collection.
        let key = match row_series_key(database_id, line.measurement.as_ref(), &schema, &values) {
            Ok(key) => key,
            Err(error) => {
                rejected += 1;
                first_rejection.get_or_insert_with(|| error.to_string());
                continue;
            }
        };
        let series_id = resolve_series(catalog, &key);

        // `ingest_row` appends at the tail of every column and rolls the
        // partial row back on error, so the row this call lands at is exactly
        // the row count observed before it. Read before the call, because the
        // count has already moved by the time it returns.
        let landing_index = memtable.row_count() as usize;
        match memtable.ingest_row(series_id, &values) {
            Ok(IngestResult::Rejected) => {
                rejected += 1;
                first_rejection.get_or_insert_with(|| {
                    "memtable rejected the row: memory budget exhausted".to_string()
                });
            }
            Ok(_) => {
                accepted += 1;
                if collect_row_indices {
                    accepted_row_indices.push(landing_index);
                    accepted_line_indices.push(line_index);
                }
                if let Some(ref mut cache) = lvc {
                    update_last_value(cache, &schema, series_id, ts_ms, &values);
                }
            }
            Err(error) => {
                rejected += 1;
                // The engine's own message names the column and the rule it
                // broke ("type mismatch at column N", "tag cardinality limit
                // exceeded for column 'x'"). Keeping it is what lets a caller
                // report why a row was dropped instead of only that one was.
                first_rejection.get_or_insert_with(|| error.to_string());
            }
        }
    }

    IngestBatchOutcome {
        accepted,
        rejected,
        first_rejection,
        accepted_row_indices,
        accepted_line_indices,
    }
}

/// Why `line` cannot be stored under `schema`: a field or tag whose value is
/// of another type than its column. `None` when every value fits.
///
/// - A numeric column (`Float64`, `Int64`) takes a numeric or boolean field.
///   A string field or a tag conflicts.
/// - A `Symbol` or `Text` column takes a tag or a string field, stored as
///   the column's type. A numeric or boolean field conflicts.
/// - A `Timestamp` column takes a numeric field or a datetime string. A
///   boolean field, a tag, or a string that is no datetime, conflicts. A tag
///   that shares the time key's name is not read as the time.
/// - An `Int64` or `Timestamp` column refuses an unsigned field past
///   `i64::MAX`.
pub fn line_type_conflict(
    schema: &super::columnar_memtable::ColumnarSchema,
    line: &IlpLine<'_>,
) -> Option<String> {
    let column_type = |name: &str| {
        schema
            .columns
            .iter()
            .find(|(column, _)| column == name)
            .map(|(_, column_type)| *column_type)
    };
    for (key, _) in &line.tags {
        if let Some(
            column_type @ (ColumnType::Float64
            | ColumnType::Int64
            | ColumnType::Decimal(_)
            | ColumnType::Uuid
            | ColumnType::Bool),
        ) = column_type(key.as_ref())
        {
            return Some(tag_conflict(key, column_type));
        }
        let time_key = schema.columns.get(schema.timestamp_idx);
        if let Some(column_type @ ColumnType::Timestamp(_)) = column_type(key.as_ref())
            && time_key.is_none_or(|(name, _)| name != key.as_ref())
        {
            return Some(tag_conflict(key, column_type));
        }
    }
    for (key, value) in &line.fields {
        let Some(column_type) = column_type(key.as_ref()) else {
            continue;
        };
        // An `Int64` or `Timestamp` cell is an `i64`: an unsigned field past
        // `i64::MAX` would wrap to a negative number.
        if let (ColumnType::Int64 | ColumnType::Timestamp(_), FieldValue::UInt(u)) =
            (column_type, value)
            && i64::try_from(*u).is_err()
        {
            return Some(format!(
                "value {u} of '{key}' is out of range for a {column_type:?} column"
            ));
        }
        // A DECIMAL, UUID or BOOLEAN column reads its field exactly, or
        // refuses it with the reason.
        if let Err(error) = declared_cell(key.as_ref(), column_type, value) {
            return Some(error.to_string());
        }
        let fits = match column_type {
            ColumnType::Float64 | ColumnType::Int64 => !matches!(value, FieldValue::Str(_)),
            ColumnType::Symbol | ColumnType::Text => matches!(value, FieldValue::Str(_)),
            ColumnType::Timestamp(_) => timestamp_ms(value).is_some(),
            ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => true,
        };
        if !fits {
            return Some(format!(
                "type conflict on '{key}': a {} field cannot be stored in a {column_type:?} \
                 column",
                field_kind(value)
            ));
        }
    }
    None
}

fn tag_conflict(key: &str, column_type: ColumnType) -> String {
    format!("type conflict on '{key}': a tag cannot be stored in a {column_type:?} column")
}

/// Record a stored row in the last-value cache: its first Float64 cell that
/// is not NULL (NULL when none), at the system-time ordinal its `_ts_system`
/// cell holds (`0` without one). A rebuild reads the same value from the
/// stored row ([`super::last_value_rebuild`]).
pub fn update_last_value(
    cache: &mut super::last_value_cache::LastValueCache,
    schema: &super::columnar_memtable::ColumnarSchema,
    series_id: nodedb_types::timeseries::SeriesId,
    ts_ms: i64,
    values: &[ColumnValue],
) {
    let value = values.iter().find_map(|v| match v {
        ColumnValue::Float64(f) => Some(*f),
        _ => None,
    });
    let ordinal = match schema.ts_system_idx().and_then(|idx| values.get(idx)) {
        Some(ColumnValue::Int64(ordinal)) => *ordinal,
        _ => 0,
    };
    cache.update(series_id, ts_ms, value, ordinal);
}

/// The timestamp and the column values `line` stores under `schema`, in
/// schema order.
///
/// A DECIMAL, UUID or BOOLEAN field that its column does not take is an
/// error, never a coerced cell. [`line_type_conflict`] refuses such a line
/// first, so an admitted line always has a row. A column the line does not
/// name is NULL, whatever its type.
pub fn line_row(
    schema: &super::columnar_memtable::ColumnarSchema,
    line: &IlpLine<'_>,
    default_timestamp_ms: i64,
    stamp: Option<RowStamp>,
) -> Result<(i64, Vec<ColumnValue>), DeclaredCellError> {
    let ts_ms = line
        .timestamp_ns
        .map(|ns| ns / 1_000_000) // ns → ms
        .unwrap_or(default_timestamp_ms);
    let mut values: Vec<ColumnValue> = Vec::with_capacity(schema.columns.len());
    {
        for (col_idx, (col_name, col_type)) in schema.columns.iter().enumerate() {
            match col_type {
                // Only the designated time column takes the line's timestamp.
                // Any other timestamp column is an ordinary column and carries
                // whatever the row itself supplied.
                ColumnType::Timestamp(_) if col_idx == schema.timestamp_idx => {
                    values.push(ColumnValue::Timestamp(ts_ms));
                }
                ColumnType::Timestamp(_) => {
                    values.push(
                        find_field_timestamp_ms(&line.fields, col_name)
                            .map_or(ColumnValue::Null, ColumnValue::Timestamp),
                    );
                }
                ColumnType::Symbol | ColumnType::Text => {
                    // Look up tag value first (tags are borrowed &str), then
                    // string field value (now an owned String after ILP
                    // unescape). A line that names neither stores NULL, never
                    // an empty string: `''` is a value of its own.
                    let val = line
                        .tags
                        .iter()
                        .find(|(key, _)| key.as_ref() == col_name)
                        .map(|(_, value)| value.to_string())
                        .or_else(|| find_field_str(&line.fields, col_name));
                    values.push(val.map_or(ColumnValue::Null, ColumnValue::Symbol));
                }
                ColumnType::Float64 => {
                    values.push(
                        find_field_f64(&line.fields, col_name)
                            .map_or(ColumnValue::Null, ColumnValue::Float64),
                    );
                }
                ColumnType::Int64 => {
                    let val = match (stamp, col_name.as_str()) {
                        (Some(s), TS_SYSTEM) => Some(s.system_ordinal),
                        (Some(s), TS_VALID_FROM) if s.bitemporal => {
                            Some(find_field_ms(&line.fields, col_name).unwrap_or(i64::MIN))
                        }
                        (Some(s), TS_VALID_UNTIL) if s.bitemporal => {
                            Some(find_field_ms(&line.fields, col_name).unwrap_or(i64::MAX))
                        }
                        _ => find_field_i64(&line.fields, col_name),
                    };
                    values.push(
                        val.map_or_else(|| absent_value(col_name, *col_type), ColumnValue::Int64),
                    );
                }
                ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => {
                    let field = line
                        .fields
                        .iter()
                        .find(|(key, _)| key.as_ref() == col_name)
                        .map(|(_, value)| value);
                    let cell = match field {
                        Some(value) => {
                            declared_cell(col_name, *col_type, value)?.unwrap_or(ColumnValue::Null)
                        }
                        None => ColumnValue::Null,
                    };
                    values.push(cell);
                }
            }
        }
    }
    Ok((ts_ms, values))
}

#[cfg(test)]
#[path = "ilp_ingest_tests.rs"]
mod tests;
