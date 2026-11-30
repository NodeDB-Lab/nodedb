// SPDX-License-Identifier: BUSL-1.1

//! One `Value` as the memtable cell of a timeseries column type.
//!
//! A staged transaction row and an added column's backfill both reach the
//! memtable as a `Value`. This is the one rule that turns either into the
//! cell the column's storage type holds.

use nodedb_types::Value;

use super::columnar_memtable::{ColumnType, ColumnValue};
use super::declared_cell::{declared_value, typed_value_cell};

/// `value` as the cell a column `name` of `column_type` stores.
///
/// `BadRequest` names the column and its type when the value is not one the
/// type holds. A DECIMAL is fitted to its typmod, and a UUID reads as its 16
/// bytes.
pub fn value_cell(
    name: &str,
    column_type: ColumnType,
    value: &Value,
) -> crate::Result<ColumnValue> {
    let mismatch = || crate::Error::BadRequest {
        detail: format!(
            "value {value:?} for timeseries column '{name}' does not fit its stored type \
             {column_type:?}"
        ),
    };
    Ok(match column_type {
        ColumnType::Timestamp(kind) => {
            ColumnValue::Timestamp(kind.literal_ms(value).ok_or_else(mismatch)?)
        }
        ColumnType::Float64 => match value {
            Value::Float(f) => ColumnValue::Float64(*f),
            Value::Integer(i) => ColumnValue::Float64(*i as f64),
            _ => return Err(mismatch()),
        },
        ColumnType::Int64 => match value {
            Value::Integer(i) => ColumnValue::Int64(*i),
            _ => return Err(mismatch()),
        },
        ColumnType::Symbol | ColumnType::Text => match value {
            Value::String(s) => ColumnValue::Symbol(s.clone()),
            _ => return Err(mismatch()),
        },
        ColumnType::Decimal(_) | ColumnType::Uuid | ColumnType::Bool => {
            declared_value(name, column_type, value)?
                .as_ref()
                .and_then(typed_value_cell)
                .ok_or_else(mismatch)?
        }
    })
}
