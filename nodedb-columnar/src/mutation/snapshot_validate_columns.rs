// SPDX-License-Identifier: Apache-2.0

//! Per-column structural validation for [`ColumnarEngineSnapshot`].

use std::collections::HashSet;

use nodedb_types::columnar::{ColumnDef, ColumnType};

use crate::error::ColumnarError;

use super::snapshot::ColumnDataSnapshot;
use super::snapshot_validate::corrupt;

/// Validate one memtable column snapshot against its schema definition and `row_count`.
pub(super) fn validate_column(
    collection: &str,
    col_idx: usize,
    col_def: &ColumnDef,
    col_snap: &ColumnDataSnapshot,
    row_count: usize,
) -> Result<(), ColumnarError> {
    if !matches_schema_type(col_def, col_snap) {
        return Err(corrupt(
            collection,
            format!(
                "column {col_idx} ('{}') expects {:?} storage",
                col_def.name, col_def.column_type
            ),
        ));
    }

    validate_validity(collection, col_def, column_valid(col_snap), row_count)?;

    match col_snap {
        ColumnDataSnapshot::Int64 { values, .. } => validate_fixed_len(
            collection,
            col_def,
            values.len(),
            row_count,
            std::mem::size_of::<i64>(),
        ),
        ColumnDataSnapshot::Float64 { values, .. } => validate_fixed_len(
            collection,
            col_def,
            values.len(),
            row_count,
            std::mem::size_of::<f64>(),
        ),
        ColumnDataSnapshot::Bool { values, .. } => validate_fixed_len(
            collection,
            col_def,
            values.len(),
            row_count,
            std::mem::size_of::<bool>(),
        ),
        ColumnDataSnapshot::Timestamp { values, .. } => validate_fixed_len(
            collection,
            col_def,
            values.len(),
            row_count,
            std::mem::size_of::<i64>(),
        ),
        ColumnDataSnapshot::Decimal { values, .. } | ColumnDataSnapshot::Uuid { values, .. } => {
            validate_fixed_len(collection, col_def, values.len(), row_count, 16)
        }
        ColumnDataSnapshot::String { data, offsets, .. }
        | ColumnDataSnapshot::Bytes { data, offsets, .. }
        | ColumnDataSnapshot::Json { data, offsets, .. }
        | ColumnDataSnapshot::Geometry { data, offsets, .. } => {
            validate_varlen(collection, col_def, data, offsets, row_count)
        }
        ColumnDataSnapshot::Vector { data, dim, .. } => {
            validate_vector(collection, col_def, data, *dim, row_count)
        }
        ColumnDataSnapshot::DictEncoded {
            ids,
            dictionary,
            valid,
        } => validate_dict_encoded(
            collection,
            col_def,
            ids,
            dictionary,
            valid.as_deref(),
            row_count,
        ),
    }
}

fn column_valid(col_snap: &ColumnDataSnapshot) -> Option<&[bool]> {
    match col_snap {
        ColumnDataSnapshot::Int64 { valid, .. }
        | ColumnDataSnapshot::Float64 { valid, .. }
        | ColumnDataSnapshot::Bool { valid, .. }
        | ColumnDataSnapshot::Timestamp { valid, .. }
        | ColumnDataSnapshot::Decimal { valid, .. }
        | ColumnDataSnapshot::Uuid { valid, .. }
        | ColumnDataSnapshot::String { valid, .. }
        | ColumnDataSnapshot::Bytes { valid, .. }
        | ColumnDataSnapshot::Json { valid, .. }
        | ColumnDataSnapshot::Geometry { valid, .. }
        | ColumnDataSnapshot::Vector { valid, .. }
        | ColumnDataSnapshot::DictEncoded { valid, .. } => valid.as_deref(),
    }
}

fn matches_schema_type(col_def: &ColumnDef, col_snap: &ColumnDataSnapshot) -> bool {
    match &col_def.column_type {
        ColumnType::Int64 => matches!(col_snap, ColumnDataSnapshot::Int64 { .. }),
        ColumnType::Float64 => matches!(col_snap, ColumnDataSnapshot::Float64 { .. }),
        ColumnType::Bool => matches!(col_snap, ColumnDataSnapshot::Bool { .. }),
        ColumnType::Timestamp
        | ColumnType::Timestamptz
        | ColumnType::SystemTimestamp
        | ColumnType::Duration => matches!(col_snap, ColumnDataSnapshot::Timestamp { .. }),
        ColumnType::Decimal(_) => matches!(col_snap, ColumnDataSnapshot::Decimal { .. }),
        ColumnType::Uuid | ColumnType::Ulid => matches!(col_snap, ColumnDataSnapshot::Uuid { .. }),
        ColumnType::String | ColumnType::Regex | ColumnType::SparseVector => {
            matches!(
                col_snap,
                ColumnDataSnapshot::String { .. } | ColumnDataSnapshot::DictEncoded { .. }
            )
        }
        ColumnType::Json => matches!(col_snap, ColumnDataSnapshot::Json { .. }),
        ColumnType::Geometry => matches!(col_snap, ColumnDataSnapshot::Geometry { .. }),
        ColumnType::Vector(expected_dim) => matches!(
            col_snap,
            ColumnDataSnapshot::Vector { dim, .. } if *expected_dim > 0 && *dim == *expected_dim
        ),
        ColumnType::Bytes
        | ColumnType::Array
        | ColumnType::Set
        | ColumnType::Range
        | ColumnType::Record => matches!(col_snap, ColumnDataSnapshot::Bytes { .. }),
        _ => matches!(col_snap, ColumnDataSnapshot::Bytes { .. }),
    }
}

fn validate_validity(
    collection: &str,
    col_def: &ColumnDef,
    valid: Option<&[bool]>,
    row_count: usize,
) -> Result<(), ColumnarError> {
    let Some(bits) = valid else {
        return Ok(());
    };
    if bits.len() != row_count {
        return Err(corrupt(
            collection,
            format!(
                "column '{}' validity length {} != row count {row_count}",
                col_def.name,
                bits.len()
            ),
        ));
    }
    if !col_def.nullable && bits.iter().any(|&present| !present) {
        return Err(corrupt(
            collection,
            format!(
                "non-nullable column '{}' has null entries in validity bitmap",
                col_def.name
            ),
        ));
    }
    Ok(())
}

fn validate_fixed_len(
    collection: &str,
    col_def: &ColumnDef,
    len: usize,
    row_count: usize,
    elem_size: usize,
) -> Result<(), ColumnarError> {
    let byte_len = row_count.checked_mul(elem_size).ok_or_else(|| {
        corrupt(
            collection,
            format!("column '{}' size overflow", col_def.name),
        )
    })?;
    if isize::try_from(byte_len).is_err() {
        return Err(corrupt(
            collection,
            format!("column '{}' size exceeds isize", col_def.name),
        ));
    }
    if len != row_count {
        return Err(corrupt(
            collection,
            format!(
                "column '{}' length {len} != row count {row_count}",
                col_def.name
            ),
        ));
    }
    Ok(())
}

fn validate_varlen(
    collection: &str,
    col_def: &ColumnDef,
    data: &[u8],
    offsets: &[u32],
    row_count: usize,
) -> Result<(), ColumnarError> {
    let expected_offsets = row_count.checked_add(1).ok_or_else(|| {
        corrupt(
            collection,
            format!("column '{}' offset count overflow", col_def.name),
        )
    })?;
    if offsets.len() != expected_offsets {
        return Err(corrupt(
            collection,
            format!(
                "column '{}' offsets length {} != expected {expected_offsets}",
                col_def.name,
                offsets.len()
            ),
        ));
    }
    if offsets.first().copied() != Some(0) {
        return Err(corrupt(
            collection,
            format!("column '{}' first offset is not 0", col_def.name),
        ));
    }
    for pair in offsets.windows(2) {
        if let [prev, next] = *pair
            && prev > next
        {
            return Err(corrupt(
                collection,
                format!(
                    "column '{}' has non-monotonic offsets ({prev} > {next})",
                    col_def.name
                ),
            ));
        }
    }
    let last = offsets.last().copied().unwrap_or(0);
    let last_usize = usize::try_from(last).map_err(|_| {
        corrupt(
            collection,
            format!("column '{}' final offset exceeds usize", col_def.name),
        )
    })?;
    if last_usize > data.len() {
        return Err(corrupt(
            collection,
            format!(
                "column '{}' final offset {last_usize} exceeds data buffer length {}",
                col_def.name,
                data.len()
            ),
        ));
    }
    Ok(())
}

fn validate_vector(
    collection: &str,
    col_def: &ColumnDef,
    data: &[f32],
    dim: u32,
    row_count: usize,
) -> Result<(), ColumnarError> {
    if dim == 0 {
        return Err(corrupt(
            collection,
            format!("vector column '{}' has dimension 0", col_def.name),
        ));
    }
    let expected_floats = row_count.checked_mul(dim as usize).ok_or_else(|| {
        corrupt(
            collection,
            format!("vector column '{}' length overflow", col_def.name),
        )
    })?;
    let expected_bytes = expected_floats
        .checked_mul(std::mem::size_of::<f32>())
        .ok_or_else(|| {
            corrupt(
                collection,
                format!("vector column '{}' byte length overflow", col_def.name),
            )
        })?;
    if isize::try_from(expected_bytes).is_err() {
        return Err(corrupt(
            collection,
            format!("vector column '{}' byte length exceeds isize", col_def.name),
        ));
    }
    if data.len() != expected_floats {
        return Err(corrupt(
            collection,
            format!(
                "vector column '{}' length {} != row_count ({row_count}) * dim ({dim})",
                col_def.name,
                data.len()
            ),
        ));
    }
    Ok(())
}

fn validate_dict_encoded(
    collection: &str,
    col_def: &ColumnDef,
    ids: &[u32],
    dictionary: &[String],
    valid: Option<&[bool]>,
    row_count: usize,
) -> Result<(), ColumnarError> {
    validate_fixed_len(
        collection,
        col_def,
        ids.len(),
        row_count,
        std::mem::size_of::<u32>(),
    )?;
    if u32::try_from(dictionary.len()).is_err() {
        return Err(corrupt(
            collection,
            format!("column '{}' dictionary exceeds u32 capacity", col_def.name),
        ));
    }
    let mut seen: HashSet<&str> = HashSet::new();
    for entry in dictionary {
        if !seen.insert(entry.as_str()) {
            return Err(corrupt(
                collection,
                format!(
                    "column '{}' dictionary has duplicate entry '{entry}'",
                    col_def.name
                ),
            ));
        }
    }
    for (row_idx, &id) in ids.iter().enumerate() {
        if valid.and_then(|bits| bits.get(row_idx)).copied() == Some(false) {
            continue;
        }
        let Ok(idx) = usize::try_from(id) else {
            return Err(corrupt(
                collection,
                format!(
                    "column '{}' dictionary id {id} overflows usize",
                    col_def.name
                ),
            ));
        };
        if idx >= dictionary.len() {
            return Err(corrupt(
                collection,
                format!(
                    "column '{}' dictionary id {id} at row {row_idx} out of range (len {})",
                    col_def.name,
                    dictionary.len()
                ),
            ));
        }
    }
    Ok(())
}
