// SPDX-License-Identifier: BUSL-1.1

//! Query streaming MV results as Arrow RecordBatch.
//!
//! Converts the in-memory aggregate state to a RecordBatch.
//!
//! Each aggregate column takes the narrowest Arrow type that holds every
//! value in it exactly:
//!
//! - `Int64` when every value is an `Integer`.
//! - `Decimal128(38, 0)` when every value is an integer, some past `i64`.
//! - `Float64` when the values are numbers and at least one is a float.
//! - `Utf8` (the value's display text) for any other mix, such as a MIN
//!   over text.
//!
//! NULL stays NULL in every type.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use nodedb_types::Value;
use rust_decimal::prelude::ToPrimitive;

use super::state::MvState;

/// Precision of an integer column past `i64`: the widest `Decimal128`.
const DECIMAL_PRECISION: u8 = 38;

/// The Arrow type of one aggregate column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnKind {
    Int64,
    Decimal,
    Float64,
    Utf8,
}

impl ColumnKind {
    fn data_type(self) -> DataType {
        match self {
            Self::Int64 => DataType::Int64,
            Self::Decimal => DataType::Decimal128(DECIMAL_PRECISION, 0),
            Self::Float64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
        }
    }
}

/// An integral `Decimal` as its exact `i128`.
fn decimal_integer(d: &rust_decimal::Decimal) -> Option<i128> {
    if d.fract().is_zero() {
        d.trunc().to_i128()
    } else {
        None
    }
}

/// The narrowest kind that holds every value of a column exactly.
fn column_kind<'a>(values: impl Iterator<Item = &'a Value>) -> ColumnKind {
    let mut kind = ColumnKind::Int64;
    for value in values {
        let this = match value {
            Value::Null | Value::Integer(_) => ColumnKind::Int64,
            Value::Decimal(d) if decimal_integer(d).is_some() => ColumnKind::Decimal,
            Value::Float(_) | Value::Decimal(_) => ColumnKind::Float64,
            _ => return ColumnKind::Utf8,
        };
        kind = match (kind, this) {
            (ColumnKind::Float64, _) | (_, ColumnKind::Float64) => ColumnKind::Float64,
            (ColumnKind::Decimal, _) | (_, ColumnKind::Decimal) => ColumnKind::Decimal,
            _ => ColumnKind::Int64,
        };
    }
    kind
}

/// One aggregate column as an Arrow array of `kind`.
fn build_column(values: &[&Value], kind: ColumnKind) -> crate::Result<ArrayRef> {
    Ok(match kind {
        ColumnKind::Int64 => Arc::new(Int64Array::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Integer(i) => Some(*i),
                    _ => None,
                })
                .collect::<Vec<_>>(),
        )),
        ColumnKind::Decimal => Arc::new(
            Decimal128Array::from(
                values
                    .iter()
                    .map(|v| match v {
                        Value::Integer(i) => Some(i128::from(*i)),
                        Value::Decimal(d) => decimal_integer(d),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(DECIMAL_PRECISION, 0)
            .map_err(|e| crate::Error::Serialization {
                format: "arrow".into(),
                detail: format!("streaming MV decimal column: {e}"),
            })?,
        ),
        ColumnKind::Float64 => Arc::new(Float64Array::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Decimal(d) => d.to_f64(),
                    other => other.as_f64(),
                })
                .collect::<Vec<_>>(),
        )),
        ColumnKind::Utf8 => Arc::new(StringArray::from(
            values
                .iter()
                .map(|v| (!v.is_null()).then(|| v.to_string()))
                .collect::<Vec<_>>(),
        )),
    })
}

/// Convert MV state to a RecordBatch.
///
/// Columns: one Utf8 column per GROUP BY key, then one column per aggregate
/// typed by its values, then the `finalized` flag. `None` when the MV has no
/// data yet. Fails when an aggregate total left the exact range, or Arrow
/// refuses a column.
pub fn mv_state_to_record_batch(mv_state: &MvState) -> crate::Result<Option<RecordBatch>> {
    let results = mv_state.read_results_with_status()?;
    if results.is_empty() {
        return Ok(None);
    }

    let num_group_cols = mv_state.group_by_columns.len();
    let mut fields: Vec<Field> = Vec::new();
    let mut columns: Vec<ArrayRef> = Vec::new();

    let decoded_keys: Vec<Vec<Option<String>>> = results
        .iter()
        .map(|(key, _, _)| super::group_key::decode_group_key(key, num_group_cols))
        .collect();

    for (i, col) in mv_state.group_by_columns.iter().enumerate() {
        let values: Vec<Option<&str>> = decoded_keys
            .iter()
            .map(|row| row.get(i).and_then(|v| v.as_deref()))
            .collect();
        fields.push(Field::new(col, DataType::Utf8, true));
        columns.push(Arc::new(StringArray::from(values)));
    }

    for (i, agg) in mv_state.aggregates.iter().enumerate() {
        let values: Vec<&Value> = results
            .iter()
            .map(|(_, row, _)| row.get(i).map_or(&Value::Null, |(_, v)| v))
            .collect();
        let kind = column_kind(values.iter().copied());
        fields.push(Field::new(&agg.output_name, kind.data_type(), true));
        columns.push(build_column(&values, kind)?);
    }

    fields.push(Field::new("finalized", DataType::Boolean, false));
    columns.push(Arc::new(BooleanArray::from(
        results.iter().map(|(_, _, f)| *f).collect::<Vec<_>>(),
    )));

    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map(Some)
        .map_err(|e| crate::Error::Serialization {
            format: "arrow".into(),
            detail: format!("streaming MV record batch: {e}"),
        })
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
