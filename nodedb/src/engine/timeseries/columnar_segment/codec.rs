// SPDX-License-Identifier: BUSL-1.1

//! Per-column encoding and decoding with codec selection.

use nodedb_codec::{ColumnCodec, ColumnStatistics, ColumnTypeHint, ResolvedColumnCodec};

use super::super::columnar_memtable::{Cells, ColumnData, ColumnType, NULL_SYMBOL_ID};
use super::error::SegmentError;
use super::fixed_cells;
use super::validity;

/// Encode a single column using the appropriate codec pipeline.
///
/// Resolves `Auto` to a concrete codec via data-aware detection before
/// encoding. The returned codec is always a `ResolvedColumnCodec` — callers
/// can store it directly in partition metadata without a further resolve step.
pub(super) fn encode_column(
    col_data: &ColumnData,
    col_type: ColumnType,
    requested_codec: ColumnCodec,
) -> Result<(Vec<u8>, ResolvedColumnCodec, ColumnStatistics), SegmentError> {
    match col_type {
        ColumnType::Timestamp(_) => {
            let cells = col_data.as_timestamps();
            let values = cells.values();
            let codec = if requested_codec == ColumnCodec::Auto {
                nodedb_codec::detect::detect_i64_codec(values)
            } else {
                requested_codec
            }
            .try_resolve()
            .map_err(|e| SegmentError::Io(format!("codec resolve ts: {e}")))?;
            let encoded = nodedb_codec::encode_i64_pipeline(values, codec.into_column_codec())
                .map_err(|e| SegmentError::Io(format!("encode ts: {e}")))?;
            let encoded = validity::frame(cells.valid(), &encoded)?;
            let stats = i64_statistics(cells, codec, encoded.len() as u64);
            Ok((encoded, codec, stats))
        }
        ColumnType::Float64 => {
            let cells = col_data.as_f64();
            let values = cells.values();
            let codec = if requested_codec == ColumnCodec::Auto {
                nodedb_codec::detect::detect_f64_codec(values)
            } else {
                requested_codec
            }
            .try_resolve()
            .map_err(|e| SegmentError::Io(format!("codec resolve f64: {e}")))?;
            let encoded = nodedb_codec::encode_f64_pipeline(values, codec.into_column_codec())
                .map_err(|e| SegmentError::Io(format!("encode f64: {e}")))?;
            let encoded = validity::frame(cells.valid(), &encoded)?;
            let stats = f64_statistics(cells, codec, encoded.len() as u64);
            Ok((encoded, codec, stats))
        }
        ColumnType::Int64 => {
            let cells = col_data.as_i64();
            let values = cells.values();
            let codec = if requested_codec == ColumnCodec::Auto {
                nodedb_codec::detect::detect_i64_codec(values)
            } else {
                requested_codec
            }
            .try_resolve()
            .map_err(|e| SegmentError::Io(format!("codec resolve i64: {e}")))?;
            let encoded = nodedb_codec::encode_i64_pipeline(values, codec.into_column_codec())
                .map_err(|e| SegmentError::Io(format!("encode i64: {e}")))?;
            let encoded = validity::frame(cells.valid(), &encoded)?;
            let stats = i64_statistics(cells, codec, encoded.len() as u64);
            Ok((encoded, codec, stats))
        }
        // A text column stores dictionary ids exactly as a symbol column does.
        ColumnType::Symbol | ColumnType::Text => {
            let values = col_data.as_symbols();
            let codec = if requested_codec == ColumnCodec::Auto {
                nodedb_codec::detect_codec(requested_codec, ColumnTypeHint::Symbol)
            } else {
                requested_codec
            }
            .try_resolve()
            .map_err(|e| SegmentError::Io(format!("codec resolve sym: {e}")))?;
            let raw: Vec<u8> = values.iter().flat_map(|id| id.to_le_bytes()).collect();
            let encoded = nodedb_codec::encode_bytes_pipeline(&raw, codec.into_column_codec())
                .map_err(|e| SegmentError::Io(format!("encode sym: {e}")))?;
            // A NULL cell stores the NULL symbol id, which names no
            // dictionary entry and does not count toward the cardinality.
            let cardinality = values
                .iter()
                .copied()
                .filter(|id| *id != NULL_SYMBOL_ID)
                .max()
                .map_or(0, |m| m + 1);
            let stats =
                ColumnStatistics::from_symbols(values, cardinality, codec, encoded.len() as u64);
            Ok((encoded, codec, stats))
        }
        ColumnType::Decimal(_) => {
            let cells = col_data.as_decimals();
            let present = cells.iter().filter(|c| c.is_some()).count();
            encode_fixed_cells(
                &fixed_cells::decimal_cells_to_bytes(cells),
                present,
                requested_codec,
            )
        }
        ColumnType::Uuid => {
            let cells = col_data.as_uuids();
            let present = cells.iter().filter(|c| c.is_some()).count();
            encode_fixed_cells(
                &fixed_cells::wide_cells_to_bytes(cells),
                present,
                requested_codec,
            )
        }
        ColumnType::Bool => {
            let cells = col_data.as_bools();
            let present = cells.iter().filter(|c| c.is_some()).count();
            encode_fixed_cells(
                &fixed_cells::bool_cells_to_bytes(cells),
                present,
                requested_codec,
            )
        }
    }
}

/// Statistics of an integer or time column over its present cells. A column
/// of only NULL has count 0 and no bound.
fn i64_statistics(cells: &Cells<i64>, codec: ResolvedColumnCodec, bytes: u64) -> ColumnStatistics {
    let mut stats = match cells.valid() {
        None => ColumnStatistics::from_i64(cells.values(), codec, bytes),
        Some(_) => {
            let present: Vec<i64> = cells.iter().flatten().collect();
            ColumnStatistics::from_i64(&present, codec, bytes)
        }
    };
    stats.compressed_bytes = bytes;
    stats.uncompressed_bytes = (cells.len() * 8) as u64;
    stats
}

/// Statistics of a float column over its present cells. A stored NaN has no
/// place between a minimum and a maximum, so a column that holds one has no
/// bound and no reader prunes on it.
fn f64_statistics(cells: &Cells<f64>, codec: ResolvedColumnCodec, bytes: u64) -> ColumnStatistics {
    let mut stats = match cells.valid() {
        None => ColumnStatistics::from_f64(cells.values(), codec, bytes),
        Some(_) => {
            let present: Vec<f64> = cells.iter().flatten().collect();
            ColumnStatistics::from_f64(&present, codec, bytes)
        }
    };
    if cells.iter().flatten().any(f64::is_nan) {
        stats.min = None;
        stats.max = None;
        stats.sum = None;
    }
    stats.compressed_bytes = bytes;
    stats.uncompressed_bytes = (cells.len() * 8) as u64;
    stats
}

/// Encode the raw fixed-width cells of a decimal, UUID or boolean column
/// ([`fixed_cells`]). `Auto` resolves to LZ4. The statistics carry the
/// non-NULL count and no min or max: a float bound of an exact decimal is
/// not exact, so no reader prunes on one.
fn encode_fixed_cells(
    raw: &[u8],
    present: usize,
    requested_codec: ColumnCodec,
) -> Result<(Vec<u8>, ResolvedColumnCodec, ColumnStatistics), SegmentError> {
    let codec = if requested_codec == ColumnCodec::Auto {
        ColumnCodec::Lz4
    } else {
        requested_codec
    }
    .try_resolve()
    .map_err(|e| SegmentError::Io(format!("codec resolve fixed cells: {e}")))?;
    let encoded = nodedb_codec::encode_bytes_pipeline(raw, codec.into_column_codec())
        .map_err(|e| SegmentError::Io(format!("encode fixed cells: {e}")))?;
    let mut stats = ColumnStatistics::new(codec);
    stats.count = present as u64;
    stats.compressed_bytes = encoded.len() as u64;
    stats.uncompressed_bytes = raw.len() as u64;
    Ok((encoded, codec, stats))
}

/// The cells of decoded `values` and their NULL `flags`.
pub(super) fn cells<T: Copy + Default>(
    values: Vec<T>,
    flags: Option<Vec<bool>>,
) -> Result<Cells<T>, SegmentError> {
    let rows = values.len();
    Cells::from_parts(values, flags).ok_or_else(|| {
        SegmentError::Corrupt(format!(
            "the NULL flags do not cover the column's {rows} rows"
        ))
    })
}

/// Decode a column file using the codec pipeline.
pub(super) fn decode_column(
    data: &[u8],
    col_type: ColumnType,
    codec: ResolvedColumnCodec,
) -> Result<ColumnData, SegmentError> {
    let map_err = |e: nodedb_codec::CodecError| SegmentError::Corrupt(format!("{codec}: {e}"));

    match col_type {
        ColumnType::Timestamp(_) => {
            let (flags, body) = validity::split(data)?;
            let values = nodedb_codec::decode_i64_pipeline(body, codec.into_column_codec())
                .map_err(map_err)?;
            let flags = flags.flags(0..values.len())?;
            Ok(ColumnData::Timestamp(cells(values, flags)?))
        }
        ColumnType::Float64 => {
            let (flags, body) = validity::split(data)?;
            let values = nodedb_codec::decode_f64_pipeline(body, codec.into_column_codec())
                .map_err(map_err)?;
            let flags = flags.flags(0..values.len())?;
            Ok(ColumnData::Float64(cells(values, flags)?))
        }
        ColumnType::Int64 => {
            let (flags, body) = validity::split(data)?;
            let values = nodedb_codec::decode_i64_pipeline(body, codec.into_column_codec())
                .map_err(map_err)?;
            let flags = flags.flags(0..values.len())?;
            Ok(ColumnData::Int64(cells(values, flags)?))
        }
        ColumnType::Symbol | ColumnType::Text => {
            let raw = nodedb_codec::decode_bytes_pipeline(data, codec.into_column_codec())
                .map_err(map_err)?;
            let ids: Vec<u32> = raw
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| u32::from_le_bytes(*c))
                .collect();
            Ok(ColumnData::Symbol(ids))
        }
        ColumnType::Decimal(_) => {
            let raw = nodedb_codec::decode_bytes_pipeline(data, codec.into_column_codec())
                .map_err(map_err)?;
            Ok(ColumnData::Decimal(fixed_cells::decimal_cells_from_bytes(
                &raw,
            )?))
        }
        ColumnType::Uuid => {
            let raw = nodedb_codec::decode_bytes_pipeline(data, codec.into_column_codec())
                .map_err(map_err)?;
            Ok(ColumnData::Uuid(fixed_cells::wide_cells_from_bytes(&raw)?))
        }
        ColumnType::Bool => {
            let raw = nodedb_codec::decode_bytes_pipeline(data, codec.into_column_codec())
                .map_err(map_err)?;
            Ok(ColumnData::Bool(fixed_cells::bool_cells_from_bytes(&raw)?))
        }
    }
}
