// SPDX-License-Identifier: BUSL-1.1

//! Readers of one named field of a parsed ILP line, one per stored cell kind.
//!
//! An ordinary column reads its field leniently, as `line_row` stores it. A
//! temporal column (`_ts_system`, `_ts_valid_from`, `_ts_valid_until`) reads
//! its field strictly through [`find_field_ms`], so no value is coerced.

use std::borrow::Cow;

use nodedb_types::columnar::schema::TS_SYSTEM;

use super::ilp::{FieldValue, IlpLine};

/// The fields of one parsed ILP line, in wire order.
type Fields<'f, 'a> = &'f [(Cow<'a, str>, FieldValue<'a>)];

/// The `_ts_system` ordinal `line` carries, as a clone copy's line carries
/// its source version's ordinal. `None` when the line names none, or names
/// one that is not a time. The temporal gate refuses the second case first.
pub fn line_system_ordinal(line: &IlpLine<'_>) -> Option<i64> {
    find_field_ms(&line.fields, TS_SYSTEM)
}

/// The millisecond a temporal field carries. Only an integer field, or an
/// unsigned field in the `i64` range, is a time. The temporal gate refuses
/// every other kind before a line reaches here, so no value is coerced.
pub(super) fn find_field_ms(fields: Fields<'_, '_>, name: &str) -> Option<i64> {
    fields.iter().find_map(|(key, value)| {
        if key.as_ref() != name {
            return None;
        }
        match value {
            FieldValue::Int(ms) => Some(*ms),
            FieldValue::UInt(ms) => i64::try_from(*ms).ok(),
            FieldValue::Float(_) | FieldValue::Bool(_) | FieldValue::Str(_) => None,
        }
    })
}

/// A time column's value, other than the designated one. `None` when the line
/// names no such field: the cell is NULL.
///
/// Numeric fields are epoch milliseconds. String fields are parsed as a
/// datetime literal. [`super::ilp_ingest::line_type_conflict`] refuses a
/// field that [`timestamp_ms`] does not read before a line reaches here.
pub(super) fn find_field_timestamp_ms(fields: Fields<'_, '_>, name: &str) -> Option<i64> {
    fields
        .iter()
        .find(|(key, _)| key.as_ref() == name)
        .and_then(|(_, value)| timestamp_ms(value))
}

/// The epoch millisecond `value` names. `None` for a boolean, and for a
/// string that is no datetime.
pub(super) fn timestamp_ms(value: &FieldValue<'_>) -> Option<i64> {
    match value {
        FieldValue::Int(i) => Some(*i),
        FieldValue::UInt(u) => i64::try_from(*u).ok(),
        FieldValue::Float(f) => Some(*f as i64),
        FieldValue::Bool(_) => None,
        FieldValue::Str(text) => {
            nodedb_types::datetime::NdbDateTime::parse(text.as_ref()).map(|dt| dt.unix_millis())
        }
    }
}

pub(super) fn find_field_str(fields: Fields<'_, '_>, name: &str) -> Option<String> {
    find_field_str_ref(fields, name).map(str::to_string)
}

/// Borrow a string field's value instead of copying it.
///
/// The ingest path copies the value, because `ColumnValue::Symbol` owns it.
/// The admission gate only probes the symbol dictionaries with it. Both read
/// through this one lookup, so the gate judges the value the ingest inserts.
pub(crate) fn find_field_str_ref<'f>(fields: Fields<'f, '_>, name: &str) -> Option<&'f str> {
    for (key, value) in fields {
        if key.as_ref() == name
            && let FieldValue::Str(value) = value
        {
            return Some(value.as_ref());
        }
    }
    None
}

/// A `Float64` column's value. An integer converts, and a boolean is `0` or
/// `1`. `None` when the line names no such field, or a string: the cell is
/// NULL.
pub(super) fn find_field_f64(fields: Fields<'_, '_>, name: &str) -> Option<f64> {
    let (_, value) = fields.iter().find(|(key, _)| key.as_ref() == name)?;
    match value {
        FieldValue::Float(f) => Some(*f),
        FieldValue::Int(i) => Some(*i as f64),
        FieldValue::UInt(u) => Some(*u as f64),
        FieldValue::Bool(b) => Some(f64::from(u8::from(*b))),
        FieldValue::Str(_) => None,
    }
}

/// An ordinary `Int64` column's value. A float is truncated, and a boolean is
/// `0` or `1`. `None` when the line names no such field, or a string: the
/// cell is NULL.
pub(super) fn find_field_i64(fields: Fields<'_, '_>, name: &str) -> Option<i64> {
    let (_, value) = fields.iter().find(|(key, _)| key.as_ref() == name)?;
    match value {
        FieldValue::Int(i) => Some(*i),
        FieldValue::UInt(u) => i64::try_from(*u).ok(),
        FieldValue::Float(f) => Some(*f as i64),
        FieldValue::Bool(b) => Some(i64::from(*b)),
        FieldValue::Str(_) => None,
    }
}

#[cfg(test)]
#[path = "ilp_fields_tests.rs"]
mod tests;
