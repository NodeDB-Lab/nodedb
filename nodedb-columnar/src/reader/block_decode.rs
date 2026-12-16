// SPDX-License-Identifier: Apache-2.0

//! Block-level decode helpers: null-fill and compressed-block decoding by the
//! column's recorded [`BlockLayout`].

use nodedb_codec::{ColumnCodec, ResolvedColumnCodec};

use crate::error::ColumnarError;
use crate::format::BlockLayout;

use super::types::DecodedColumn;

/// Create an empty DecodedColumn for the given layout.
pub(super) fn empty_decoded(layout: BlockLayout) -> DecodedColumn {
    match layout {
        BlockLayout::Int64 => DecodedColumn::Int64 {
            values: Vec::new(),
            valid: Vec::new(),
        },
        BlockLayout::Float64 => DecodedColumn::Float64 {
            values: Vec::new(),
            valid: Vec::new(),
        },
        BlockLayout::PackedBool => DecodedColumn::Bool {
            values: Vec::new(),
            valid: Vec::new(),
        },
        BlockLayout::VarLen | BlockLayout::FixedWidth => DecodedColumn::Binary {
            data: Vec::new(),
            offsets: Vec::new(),
            valid: Vec::new(),
        },
        BlockLayout::DictIds => DecodedColumn::DictEncoded {
            ids: Vec::new(),
            dictionary: Vec::new(), // Populated during decode_block.
            valid: Vec::new(),
        },
    }
}

/// Append null-fill rows for a skipped block.
pub(super) fn append_null_fill(result: &mut DecodedColumn, row_count: usize) {
    match result {
        DecodedColumn::Int64 { values, valid } => {
            values.extend(std::iter::repeat_n(0i64, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
        DecodedColumn::Float64 { values, valid } => {
            values.extend(std::iter::repeat_n(0.0f64, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
        DecodedColumn::Timestamp { values, valid } => {
            values.extend(std::iter::repeat_n(0i64, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
        DecodedColumn::Bool { values, valid } => {
            values.extend(std::iter::repeat_n(false, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
        DecodedColumn::Binary {
            data: _,
            offsets,
            valid,
        } => {
            let last = *offsets.last().unwrap_or(&0);
            // For null-fill: each null row has zero-length data.
            // Need row_count + 1 offsets if this is the first block, else row_count.
            if offsets.is_empty() {
                offsets.push(last); // Initial sentinel for first block.
            }
            offsets.extend(std::iter::repeat_n(last, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
        DecodedColumn::DictEncoded { ids, valid, .. } => {
            ids.extend(std::iter::repeat_n(0u32, row_count));
            valid.extend(std::iter::repeat_n(false, row_count));
        }
    }
}

/// Get the current length of the validity vector in a DecodedColumn.
pub(super) fn result_valid_len(result: &DecodedColumn) -> usize {
    match result {
        DecodedColumn::Int64 { valid, .. }
        | DecodedColumn::Float64 { valid, .. }
        | DecodedColumn::Timestamp { valid, .. }
        | DecodedColumn::Bool { valid, .. }
        | DecodedColumn::Binary { valid, .. }
        | DecodedColumn::DictEncoded { valid, .. } => valid.len(),
    }
}

/// Get a mutable slice of the validity vector starting from `offset`.
pub(super) fn result_valid_slice_mut(result: &mut DecodedColumn, offset: usize) -> &mut [bool] {
    match result {
        DecodedColumn::Int64 { valid, .. }
        | DecodedColumn::Float64 { valid, .. }
        | DecodedColumn::Timestamp { valid, .. }
        | DecodedColumn::Bool { valid, .. }
        | DecodedColumn::Binary { valid, .. }
        | DecodedColumn::DictEncoded { valid, .. } => &mut valid[offset..],
    }
}

#[cfg(test)]
thread_local! {
    /// Blocks `decode_block` decoded on this thread, for tests that prove a
    /// skipped block is never decoded.
    static DECODED_BLOCKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Blocks `decode_block` decoded on this thread so far.
#[cfg(test)]
pub(crate) fn decoded_block_count() -> usize {
    DECODED_BLOCKS.with(std::cell::Cell::get)
}

/// Decode a single block and append results to the DecodedColumn.
pub(super) fn decode_block(
    result: &mut DecodedColumn,
    block_data: &[u8],
    layout: BlockLayout,
    codec: ResolvedColumnCodec,
    row_count: usize,
    dictionary: Option<&[String]>,
) -> Result<(), ColumnarError> {
    #[cfg(test)]
    DECODED_BLOCKS.with(|count| count.set(count.get() + 1));
    let bitmap_size = row_count.div_ceil(8);

    if block_data.len() < bitmap_size {
        return Err(ColumnarError::TruncatedSegment {
            expected: bitmap_size,
            got: block_data.len(),
        });
    }

    let bitmap = &block_data[..bitmap_size];
    let payload = &block_data[bitmap_size..];

    // Extract validity from bitmap.
    let valid: Vec<bool> = (0..row_count)
        .map(|i| bitmap[i / 8] & (1 << (i % 8)) != 0)
        .collect();

    match layout {
        BlockLayout::Int64 => {
            let DecodedColumn::Int64 { values, valid: v } = result else {
                append_null_fill(result, row_count);
                return Ok(());
            };
            let decoded = nodedb_codec::decode_i64_pipeline(payload, codec.into_column_codec())?;
            check_decoded_len("int64", decoded.len(), row_count)?;
            values.extend_from_slice(&decoded);
            v.extend_from_slice(&valid);
        }
        BlockLayout::Float64 => {
            let DecodedColumn::Float64 { values, valid: v } = result else {
                append_null_fill(result, row_count);
                return Ok(());
            };
            let decoded = nodedb_codec::decode_f64_pipeline(payload, codec.into_column_codec())?;
            check_decoded_len("float64", decoded.len(), row_count)?;
            values.extend_from_slice(&decoded);
            v.extend_from_slice(&valid);
        }
        BlockLayout::PackedBool => {
            let DecodedColumn::Bool { values, valid: v } = result else {
                append_null_fill(result, row_count);
                return Ok(());
            };
            let packed = nodedb_codec::decode_bytes_pipeline(payload, codec.into_column_codec())?;
            if packed.len() != bitmap_size {
                return Err(block_corruption(format!(
                    "packed bool block holds {} bytes for {row_count} rows",
                    packed.len()
                )));
            }
            values.extend((0..row_count).map(|i| packed[i / 8] & (1 << (i % 8)) != 0));
            v.extend_from_slice(&valid);
        }
        BlockLayout::VarLen => {
            let DecodedColumn::Binary {
                data,
                offsets,
                valid: v,
            } = result
            else {
                append_null_fill(result, row_count);
                return Ok(());
            };
            // Variable-length layout: [offset_len: u32][compressed_offsets][compressed_data].
            if payload.len() < 4 {
                return Err(ColumnarError::TruncatedSegment {
                    expected: bitmap_size.checked_add(4).ok_or_else(|| {
                        ColumnarError::Corruption {
                            segment_id: None,
                            reason: "variable-length bitmap range overflow".into(),
                            offset: None,
                        }
                    })?,
                    got: block_data.len(),
                });
            }
            let offset_len = usize::try_from(u32::from_le_bytes([
                payload[0], payload[1], payload[2], payload[3],
            ]))
            .map_err(|_| ColumnarError::Corruption {
                segment_id: None,
                reason: "variable-length offset table length does not fit usize".into(),
                offset: None,
            })?;
            let offset_end =
                4usize
                    .checked_add(offset_len)
                    .ok_or_else(|| ColumnarError::Corruption {
                        segment_id: None,
                        reason: "variable-length offset table range overflow".into(),
                        offset: None,
                    })?;
            let offset_data =
                payload
                    .get(4..offset_end)
                    .ok_or(ColumnarError::TruncatedSegment {
                        expected: bitmap_size.checked_add(offset_end).ok_or_else(|| {
                            ColumnarError::Corruption {
                                segment_id: None,
                                reason: "variable-length block length overflow".into(),
                                offset: None,
                            }
                        })?,
                        got: block_data.len(),
                    })?;
            let string_data =
                payload
                    .get(offset_end..)
                    .ok_or_else(|| ColumnarError::Corruption {
                        segment_id: None,
                        reason: "variable-length data range is invalid".into(),
                        offset: None,
                    })?;

            let decoded_offsets =
                nodedb_codec::decode_i64_pipeline(offset_data, ColumnCodec::DeltaFastLanesLz4)?;
            let decoded_bytes =
                nodedb_codec::decode_bytes_pipeline(string_data, codec.into_column_codec())?;

            // The block's offsets are relative to its first byte: row_count + 1
            // entries, the first 0, the last the block's byte length.
            if decoded_offsets.len() != row_count + 1
                || decoded_offsets.first() != Some(&0)
                || decoded_offsets.windows(2).any(|w| w[0] > w[1])
                || decoded_offsets
                    .last()
                    .is_some_and(|&end| usize::try_from(end) != Ok(decoded_bytes.len()))
            {
                return Err(block_corruption(format!(
                    "variable-length offset table of {} entries does not span {} bytes \
                     for {row_count} rows",
                    decoded_offsets.len(),
                    decoded_bytes.len()
                )));
            }
            append_block_offsets(data, offsets, &decoded_offsets[1..])?;
            data.extend_from_slice(&decoded_bytes);
            v.extend_from_slice(&valid);
        }
        BlockLayout::FixedWidth => {
            let DecodedColumn::Binary {
                data,
                offsets,
                valid: v,
            } = result
            else {
                append_null_fill(result, row_count);
                return Ok(());
            };
            let decoded_bytes =
                nodedb_codec::decode_bytes_pipeline(payload, codec.into_column_codec())?;
            // Every row holds a full cell, so the block divides evenly.
            let width = decoded_bytes.len().checked_div(row_count).unwrap_or(0);
            if width * row_count != decoded_bytes.len() {
                return Err(block_corruption(format!(
                    "fixed-width block of {} bytes does not divide into {row_count} rows",
                    decoded_bytes.len()
                )));
            }
            let ends: Vec<i64> = (1..=row_count)
                .map(|i| i64::try_from(i * width))
                .collect::<Result<_, _>>()
                .map_err(|_| block_corruption("fixed-width cell end exceeds i64".into()))?;
            append_block_offsets(data, offsets, &ends)?;
            data.extend_from_slice(&decoded_bytes);
            v.extend_from_slice(&valid);
        }
        BlockLayout::DictIds => {
            let DecodedColumn::DictEncoded {
                ids,
                dictionary: col_dict,
                valid: v,
            } = result
            else {
                append_null_fill(result, row_count);
                return Ok(());
            };

            // IDs are stored as i64 via DeltaFastLanesLz4.
            let decoded =
                nodedb_codec::decode_i64_pipeline(payload, ColumnCodec::DeltaFastLanesLz4)?;
            check_decoded_len("dict-ID", decoded.len(), row_count)?;
            let converted: Vec<u32> = decoded
                .iter()
                .map(|&id| {
                    u32::try_from(id).map_err(|_| {
                        block_corruption(format!("dict-ID {id} is outside u32 range"))
                    })
                })
                .collect::<Result<_, _>>()?;
            ids.extend(converted);
            v.extend_from_slice(&valid);

            // Populate the dictionary on the first block that provides it.
            if col_dict.is_empty()
                && let Some(dict) = dictionary
            {
                col_dict.extend_from_slice(dict);
            }
        }
    }

    Ok(())
}

/// Append one block's row end offsets, rebased onto the end of `data`.
///
/// `ends` holds each row's end relative to the block's first byte. The start
/// sentinel is pushed once, before the first row of the column, so `offsets`
/// always holds one more entry than the rows decoded so far.
fn append_block_offsets(
    data: &[u8],
    offsets: &mut Vec<u32>,
    ends: &[i64],
) -> Result<(), ColumnarError> {
    let base = data.len();
    if offsets.is_empty() {
        offsets.push(absolute_offset(base, 0)?);
    }
    for &end in ends {
        let relative = usize::try_from(end)
            .map_err(|_| block_corruption(format!("negative row end offset {end}")))?;
        offsets.push(absolute_offset(base, relative)?);
    }
    Ok(())
}

/// `base + relative` as a `u32` column offset.
fn absolute_offset(base: usize, relative: usize) -> Result<u32, ColumnarError> {
    base.checked_add(relative)
        .and_then(|offset| u32::try_from(offset).ok())
        .ok_or_else(|| block_corruption(format!("column offset {base} + {relative} exceeds u32")))
}

fn check_decoded_len(layout: &str, got: usize, expected: usize) -> Result<(), ColumnarError> {
    if got != expected {
        return Err(block_corruption(format!(
            "{layout} block holds {got} values for {expected} rows"
        )));
    }
    Ok(())
}

fn block_corruption(reason: String) -> ColumnarError {
    ColumnarError::Corruption {
        segment_id: None,
        reason,
        offset: None,
    }
}

#[cfg(test)]
#[path = "block_decode_tests.rs"]
mod tests;
