// SPDX-License-Identifier: BUSL-1.1

//! Bridge between the timeseries-specific columnar types and the shared
//! `nodedb-columnar` crate types.
//!
//! The timeseries engine has `Symbol` columns (dictionary-encoded tags) that
//! don't exist in the shared columnar format. This bridge converts timeseries
//! drain results into the shared format for segment writing, handling Symbol
//! columns by writing them as Int64 (their u32 symbol IDs cast to i64).
//!
//! Symbol dictionaries are persisted separately alongside the segment.

use nodedb_columnar::format::BlockStats;
use nodedb_columnar::memtable::ColumnData as SharedColumnData;
use nodedb_columnar::predicate::ScanPredicate;
use nodedb_columnar::reader::{DecodedColumn, SegmentReader};
use nodedb_columnar::writer::SegmentWriter;
use nodedb_mem::ScopedMemory;
use nodedb_types::InstantKind;
use nodedb_types::columnar::{ColumnDef, ColumnType as SharedColumnType, ColumnarSchema};

use super::columnar_memtable::{
    Cells, ColumnData as TsColumnData, ColumnType as TsColumnType, ColumnarDrainResult, TimeKind,
};

/// Convert a timeseries ColumnarSchema to a shared ColumnarSchema.
///
/// `Symbol` columns are mapped to `Int64` in the shared schema (the u32
/// symbol IDs are stored as i64). The symbol dictionary is persisted
/// separately.
pub fn ts_schema_to_shared(ts_schema: &super::columnar_memtable::ColumnarSchema) -> ColumnarSchema {
    let columns: Vec<ColumnDef> = ts_schema
        .columns
        .iter()
        .enumerate()
        .map(|(idx, (name, ts_type))| {
            let shared_type = ts_column_type_to_shared(*ts_type);
            // Every column but the designated time column holds NULL cells. A
            // symbol NULL is the NULL symbol id, an integer.
            let is_symbol = matches!(ts_type, TsColumnType::Symbol | TsColumnType::Text);
            if idx == ts_schema.timestamp_idx || is_symbol {
                ColumnDef::required(name.clone(), shared_type)
            } else {
                ColumnDef::nullable(name.clone(), shared_type)
            }
        })
        .collect();

    // Schema validation can't fail here since we're converting known-good types.
    ColumnarSchema {
        columns,
        version: 1,
    }
}

/// Map a timeseries ColumnType to a shared ColumnType.
///
/// A time column maps by its kind: a naive instant is `Timestamp`, a UTC
/// instant is `Timestamptz`, and a `Millis` column is the `Int64` its
/// declaration named. All three share `i64` storage on both sides.
fn ts_column_type_to_shared(ts_type: TsColumnType) -> SharedColumnType {
    match ts_type {
        TsColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive)) => {
            SharedColumnType::Timestamp
        }
        TsColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc)) => {
            SharedColumnType::Timestamptz
        }
        TsColumnType::Timestamp(TimeKind::Millis) => SharedColumnType::Int64,
        TsColumnType::Float64 => SharedColumnType::Float64,
        TsColumnType::Int64 => SharedColumnType::Int64,
        // Symbol and text columns store u32 dictionary ids, represented as
        // Int64 in the shared format.
        TsColumnType::Symbol | TsColumnType::Text => SharedColumnType::Int64,
        TsColumnType::Decimal(_) => SharedColumnType::Decimal(None),
        TsColumnType::Uuid => SharedColumnType::Uuid,
        TsColumnType::Bool => SharedColumnType::Bool,
    }
}

/// Convert timeseries column data to shared ColumnData for the SegmentWriter.
///
/// Returns a Vec of shared ColumnData plus the row count.
pub fn ts_drain_to_shared_columns(drain: &ColumnarDrainResult) -> (Vec<SharedColumnData>, usize) {
    let row_count = drain.row_count as usize;
    let mut shared_columns = Vec::with_capacity(drain.columns.len());

    for (i, ts_col) in drain.columns.iter().enumerate() {
        let ts_type = drain.schema.columns[i].1;
        let shared = ts_column_to_shared(ts_col, ts_type, row_count);
        shared_columns.push(shared);
    }

    (shared_columns, row_count)
}

/// The shared validity flags of `cells`: `None` when no cell is NULL.
fn validity<T: Copy + Default>(cells: &Cells<T>) -> Option<Vec<bool>> {
    cells.valid().map(<[bool]>::to_vec)
}

/// Convert a single timeseries ColumnData to a shared ColumnData. A NULL
/// number or time cell stays NULL.
fn ts_column_to_shared(
    ts_col: &TsColumnData,
    ts_type: TsColumnType,
    row_count: usize,
) -> SharedColumnData {
    match (ts_col, ts_type) {
        (TsColumnData::Timestamp(values), TsColumnType::Timestamp(TimeKind::Instant(_))) => {
            SharedColumnData::Timestamp {
                values: values.values().to_vec(),
                valid: validity(values),
            }
        }
        (TsColumnData::Timestamp(values), TsColumnType::Timestamp(TimeKind::Millis)) => {
            SharedColumnData::Int64 {
                values: values.values().to_vec(),
                valid: validity(values),
            }
        }
        (TsColumnData::Float64(values), TsColumnType::Float64) => SharedColumnData::Float64 {
            values: values.values().to_vec(),
            valid: validity(values),
        },
        (TsColumnData::Int64(values), TsColumnType::Int64) => SharedColumnData::Int64 {
            values: values.values().to_vec(),
            valid: validity(values),
        },
        (TsColumnData::Symbol(sym_ids), TsColumnType::Symbol | TsColumnType::Text) => {
            // Convert u32 symbol IDs to i64 for the shared Int64 column.
            SharedColumnData::Int64 {
                values: sym_ids.iter().map(|&id| id as i64).collect(),
                valid: None,
            }
        }
        (TsColumnData::Decimal(cells), TsColumnType::Decimal(_)) => SharedColumnData::Decimal {
            values: cells
                .iter()
                .map(|d| d.map_or([0; 16], |d| d.serialize()))
                .collect(),
            valid: Some(cells.iter().map(Option::is_some).collect()),
        },
        (TsColumnData::Uuid(cells), TsColumnType::Uuid) => SharedColumnData::Uuid {
            values: cells.iter().map(|u| u.unwrap_or([0; 16])).collect(),
            valid: Some(cells.iter().map(Option::is_some).collect()),
        },
        (TsColumnData::Bool(cells), TsColumnType::Bool) => SharedColumnData::Bool {
            values: cells.iter().map(|b| b.unwrap_or(false)).collect(),
            valid: Some(cells.iter().map(Option::is_some).collect()),
        },
        // Fallback: shouldn't happen if schema is consistent.
        _ => SharedColumnData::Int64 {
            values: vec![0; row_count],
            valid: Some(vec![false; row_count]),
        },
    }
}

/// Write a timeseries drain result as a shared columnar segment.
///
/// Returns the segment bytes. The caller is responsible for persisting the
/// symbol dictionaries separately.
///
/// When `kek` is `Some`, the segment is wrapped in an AES-256-GCM SEGC
/// envelope before being returned.
pub fn write_ts_drain_as_segment(
    drain: &ColumnarDrainResult,
    kek: Option<&nodedb_wal::crypto::WalEncryptionKey>,
    memory: ScopedMemory,
) -> Result<Vec<u8>, nodedb_columnar::ColumnarError> {
    let shared_schema = ts_schema_to_shared(&drain.schema);
    let (shared_columns, row_count) = ts_drain_to_shared_columns(drain);

    let writer = SegmentWriter::new(nodedb_columnar::writer::PROFILE_TIMESERIES, memory);
    writer.write_segment(&shared_schema, &shared_columns, row_count, kek)
}

/// Read block statistics from a shared segment footer for timeseries queries.
///
/// Returns the timestamp column's block stats (for time-range predicate pushdown).
pub fn extract_timestamp_block_stats(
    segment_data: &[u8],
) -> Result<Vec<BlockStats>, nodedb_columnar::ColumnarError> {
    let reader = SegmentReader::open(segment_data)?;
    let footer = reader.footer();

    // Timestamp is always column 0 in timeseries schemas.
    if footer.columns.is_empty() {
        return Ok(Vec::new());
    }
    Ok(footer.columns[0].block_stats.clone())
}

// ---------------------------------------------------------------------------
// Read path: shared segment → timeseries query data
// ---------------------------------------------------------------------------

/// Result of scanning a shared-format segment for timeseries data.
pub struct TsScanResult {
    /// Timestamp values (microseconds or milliseconds depending on schema).
    pub timestamps: Vec<i64>,
    /// Value column data (f64 for metrics).
    pub values: Vec<f64>,
    /// Validity masks — false for rows filtered out by predicates or block skip.
    pub ts_valid: Vec<bool>,
    pub val_valid: Vec<bool>,
}

/// Scan a shared-format segment for timeseries data with time-range filtering.
///
/// Uses block-level predicate pushdown: blocks whose timestamp range doesn't
/// overlap `[start_ms, end_ms]` are skipped entirely (not decompressed).
///
/// `ts_col_idx` is the timestamp column index (typically 0).
/// `val_col_idx` is the value column index to read.
pub fn scan_shared_segment(
    segment_data: &[u8],
    ts_col_idx: usize,
    val_col_idx: usize,
    start_ms: i64,
    end_ms: i64,
) -> Result<TsScanResult, nodedb_columnar::ColumnarError> {
    let reader = SegmentReader::open(segment_data)?;

    // Build predicates for block-level time-range skip.
    // Timestamp blocks with max < start or min > end can be skipped.
    // Use the lossless i64 constructors so that timestamps outside ±2^53
    // (which don't round-trip through f64 exactly) are compared correctly
    // against the exact min_i64/max_i64 fields written by BlockStats::integer().
    let predicates = vec![
        ScanPredicate::gte_i64(ts_col_idx, start_ms),
        ScanPredicate::lte_i64(ts_col_idx, end_ms),
    ];

    // Both columns decode only the blocks the timestamp statistics keep, so
    // a skipped block decodes in neither column and rows stay aligned.
    let selection = reader.select_blocks(&predicates);
    let mut decoded = reader
        .read_columns_selected(&[ts_col_idx, val_col_idx], &selection)?
        .into_iter();
    let (Some(ts_decoded), Some(val_decoded)) = (decoded.next(), decoded.next()) else {
        return Err(nodedb_columnar::ColumnarError::ColumnOutOfRange {
            index: val_col_idx,
            count: reader.column_count(),
        });
    };
    let (timestamps, ts_valid) = decoded_to_i64(ts_decoded);
    let (values, val_valid) = decoded_to_f64(val_decoded);

    Ok(TsScanResult {
        timestamps,
        values,
        ts_valid,
        val_valid,
    })
}

/// Scan a shared-format segment, returning only rows within a time range.
///
/// Unlike `scan_shared_segment` which does block-level filtering, this
/// additionally applies row-level filtering, returning only exact matches.
pub fn scan_shared_segment_filtered(
    segment_data: &[u8],
    ts_col_idx: usize,
    val_col_idx: usize,
    start_ms: i64,
    end_ms: i64,
) -> Result<(Vec<i64>, Vec<f64>), nodedb_columnar::ColumnarError> {
    let scan = scan_shared_segment(segment_data, ts_col_idx, val_col_idx, start_ms, end_ms)?;

    // Row-level filter: keep only rows where ts is within range AND valid.
    let mut filtered_ts = Vec::new();
    let mut filtered_vals = Vec::new();

    for i in 0..scan.timestamps.len() {
        if scan.ts_valid[i]
            && scan.val_valid[i]
            && scan.timestamps[i] >= start_ms
            && scan.timestamps[i] <= end_ms
        {
            filtered_ts.push(scan.timestamps[i]);
            filtered_vals.push(scan.values[i]);
        }
    }

    Ok((filtered_ts, filtered_vals))
}

/// Read a single column from a shared segment by index.
///
/// For timeseries queries that need an arbitrary column (e.g., tag columns
/// for GROUP BY).
pub fn read_column_from_shared(
    segment_data: &[u8],
    col_idx: usize,
) -> Result<DecodedColumn, nodedb_columnar::ColumnarError> {
    let reader = SegmentReader::open(segment_data)?;
    reader.read_column(col_idx)
}

/// Extract i64 values and validity from a DecodedColumn.
fn decoded_to_i64(col: DecodedColumn) -> (Vec<i64>, Vec<bool>) {
    match col {
        DecodedColumn::Int64 { values, valid } => (values, valid),
        DecodedColumn::Timestamp { values, valid } => (values, valid),
        DecodedColumn::Float64 { values, valid } => {
            (values.into_iter().map(|f| f as i64).collect(), valid)
        }
        _ => (Vec::new(), Vec::new()),
    }
}

/// Extract f64 values and validity from a DecodedColumn.
fn decoded_to_f64(col: DecodedColumn) -> (Vec<f64>, Vec<bool>) {
    match col {
        DecodedColumn::Float64 { values, valid } => (values, valid),
        DecodedColumn::Int64 { values, valid } => {
            (values.into_iter().map(|i| i as f64).collect(), valid)
        }
        DecodedColumn::Timestamp { values, valid } => {
            (values.into_iter().map(|i| i as f64).collect(), valid)
        }
        _ => (Vec::new(), Vec::new()),
    }
}

#[cfg(test)]
#[path = "columnar_bridge_tests.rs"]
mod tests;
