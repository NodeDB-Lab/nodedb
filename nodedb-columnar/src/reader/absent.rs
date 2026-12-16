// SPDX-License-Identifier: Apache-2.0

//! Columns a segment does not hold.
//!
//! A segment holds the columns its schema had when it was written.
//! `ALTER ... ADD COLUMN` appends columns to the schema, so a segment written
//! before the ALTER holds fewer columns than the schema a reader asks with.
//! Every row of such a segment reads an added column as the column's
//! backfill, the DEFAULT the ALTER evaluated, or NULL when it has none.

use nodedb_types::columnar::ColumnDef;
use nodedb_types::value::Value;

use crate::error::ColumnarError;
use crate::memtable::ColumnData;
use crate::predicate::ScanPredicate;
use crate::writer::constant_block_stats;

use super::types::DecodedColumn;

/// The value an old row reads for `def`.
pub(crate) fn backfill_of(def: &ColumnDef) -> Result<Value, ColumnarError> {
    def.backfill_value()
        .map_err(|source| ColumnarError::MsgpackDeserialize {
            column: def.name.clone(),
            source,
        })
}

fn backfill_cell_from(def: &ColumnDef, value: &Value) -> Result<ColumnData, ColumnarError> {
    let mut cell = ColumnData::new(&def.column_type, true);
    cell.push(value, &def.name, &def.column_type)?;
    Ok(cell)
}

/// One stored cell of `def` that holds its backfill.
pub(crate) fn backfill_cell(def: &ColumnDef) -> Result<ColumnData, ColumnarError> {
    backfill_cell_from(def, &backfill_of(def)?)
}

/// Check that `value` is a backfill `def` can store.
///
/// Non-nullable columns reject `Value::Null` with [`ColumnarError::NullViolation`].
pub(crate) fn check_backfill_for_column(
    def: &ColumnDef,
    value: &Value,
) -> Result<(), ColumnarError> {
    if !def.nullable && matches!(value, Value::Null) {
        return Err(ColumnarError::NullViolation(def.name.clone()));
    }
    backfill_cell_from(def, value).map(|_| ())
}

/// Check that the backfill of `def` is a value its column stores.
///
/// `ALTER ... ADD COLUMN` runs this before the catalog entry commits. A live
/// engine stores the same value in each buffered row when it adopts the
/// column, so the adopt never refuses a backfill this accepts.
pub fn check_backfill(def: &ColumnDef) -> Result<(), ColumnarError> {
    check_backfill_for_column(def, &backfill_of(def)?)
}

/// The decoded column of `row_count` rows that each read the backfill of
/// `def`: the column a segment written before `def` existed reads.
pub(crate) fn absent_column(
    def: &ColumnDef,
    row_count: usize,
) -> Result<DecodedColumn, ColumnarError> {
    let cell = backfill_cell(def)?;
    let is_valid = cell
        .validity_or_all_true()
        .first()
        .copied()
        .unwrap_or(false);
    let valid = vec![is_valid; row_count];
    let column = match &cell {
        ColumnData::Int64 { values, .. } | ColumnData::Timestamp { values, .. } => {
            DecodedColumn::Int64 {
                values: vec![first(values, def)?; row_count],
                valid,
            }
        }
        ColumnData::Float64 { values, .. } => DecodedColumn::Float64 {
            values: vec![first(values, def)?; row_count],
            valid,
        },
        ColumnData::Bool { values, .. } => DecodedColumn::Bool {
            values: vec![first(values, def)?; row_count],
            valid,
        },
        ColumnData::Decimal { values, .. } | ColumnData::Uuid { values, .. } => {
            repeated_binary(&first(values, def)?, row_count, valid, def)?
        }
        ColumnData::String { data, offsets, .. }
        | ColumnData::Bytes { data, offsets, .. }
        | ColumnData::Json { data, offsets, .. }
        | ColumnData::Geometry { data, offsets, .. } => {
            let start = offsets.first().copied().unwrap_or(0) as usize;
            let end = offsets.get(1).copied().unwrap_or(0) as usize;
            let bytes = data.get(start..end).ok_or_else(|| cell_error(def))?;
            repeated_binary(bytes, row_count, valid, def)?
        }
        ColumnData::Vector { data, .. } => {
            let bytes: Vec<u8> = data.iter().flat_map(|f| f.to_le_bytes()).collect();
            repeated_binary(&bytes, row_count, valid, def)?
        }
        ColumnData::DictEncoded {
            ids, dictionary, ..
        } => DecodedColumn::DictEncoded {
            ids: vec![first(ids, def)?; row_count],
            dictionary: dictionary.clone(),
            valid,
        },
    };
    Ok(column)
}

/// Whether `predicate`, on a column `def` the segment does not hold, rules
/// out every row of the segment.
///
/// Every row holds the backfill, so the segment reads as one block whose
/// statistics are those of that one value. A NULL backfill satisfies no
/// comparison, so it rules out every row.
pub(crate) fn backfill_rules_out(
    def: &ColumnDef,
    predicate: &ScanPredicate,
) -> Result<bool, ColumnarError> {
    let value = backfill_of(def)?;
    if value == Value::Null {
        return Ok(true);
    }
    let cell = backfill_cell_from(def, &value)?;
    let stats = constant_block_stats(&def.name, &cell, 1)?;
    Ok(predicate.can_skip_block(&stats))
}

/// Cell 0 of a one-cell column.
fn first<T: Clone>(values: &[T], def: &ColumnDef) -> Result<T, ColumnarError> {
    values.first().cloned().ok_or_else(|| cell_error(def))
}

/// A binary column of `row_count` rows that each hold `bytes`.
fn repeated_binary(
    bytes: &[u8],
    row_count: usize,
    valid: Vec<bool>,
    def: &ColumnDef,
) -> Result<DecodedColumn, ColumnarError> {
    let total = bytes
        .len()
        .checked_mul(row_count)
        .filter(|&total| u32::try_from(total).is_ok())
        .ok_or_else(|| {
            ColumnarError::Serialization(format!(
                "column '{}': {row_count} rows of a {}-byte backfill exceed the u32 offset range",
                def.name,
                bytes.len()
            ))
        })?;
    let mut data = Vec::with_capacity(total);
    let mut offsets = Vec::with_capacity(row_count + 1);
    offsets.push(0u32);
    for _ in 0..row_count {
        data.extend_from_slice(bytes);
        // `total` fits u32, so every prefix length does too.
        offsets.push(data.len() as u32);
    }
    Ok(DecodedColumn::Binary {
        data,
        offsets,
        valid,
    })
}

fn cell_error(def: &ColumnDef) -> ColumnarError {
    ColumnarError::MemtableCellCorrupt {
        column: def.name.clone(),
        row: 0,
        reason: "the backfill cell holds no value".into(),
    }
}
