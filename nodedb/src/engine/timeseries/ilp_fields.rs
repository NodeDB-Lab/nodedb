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

/// Read a non-designated timestamp column's value from the line's field set.
///
/// Numeric fields are epoch milliseconds. String fields are parsed as a
/// datetime literal. A field that is absent or unparseable yields 0, the
/// same floor the numeric column readers use when no value is supplied.
pub(super) fn find_field_timestamp_ms(fields: Fields<'_, '_>, name: &str) -> i64 {
    for (key, value) in fields {
        if key.as_ref() != name {
            continue;
        }
        return match value {
            FieldValue::Int(i) => *i,
            FieldValue::UInt(u) => *u as i64,
            FieldValue::Float(f) => *f as i64,
            FieldValue::Bool(_) => 0,
            FieldValue::Str(text) => nodedb_types::datetime::NdbDateTime::parse(text.as_ref())
                .map(|dt| dt.unix_millis())
                .unwrap_or(0),
        };
    }
    0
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

pub(super) fn find_field_f64(fields: Fields<'_, '_>, name: &str) -> f64 {
    for (key, value) in fields {
        if key.as_ref() == name {
            return match value {
                FieldValue::Float(f) => *f,
                FieldValue::Int(i) => *i as f64,
                FieldValue::UInt(u) => *u as f64,
                FieldValue::Bool(b) => {
                    if *b {
                        1.0
                    } else {
                        0.0
                    }
                }
                FieldValue::Str(_) => f64::NAN,
            };
        }
    }
    f64::NAN
}

/// An ordinary `Int64` column's value. A float is truncated, a boolean is
/// `0` or `1`, and a string or an absent field is `0`.
pub(super) fn find_field_i64(fields: Fields<'_, '_>, name: &str) -> i64 {
    for (key, value) in fields {
        if key.as_ref() == name {
            return match value {
                FieldValue::Int(i) => *i,
                FieldValue::UInt(u) => *u as i64,
                FieldValue::Float(f) => *f as i64,
                FieldValue::Bool(b) => {
                    if *b {
                        1
                    } else {
                        0
                    }
                }
                FieldValue::Str(_) => 0,
            };
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::timeseries::ilp::parse_batch;

    /// A clone copy's `_ts_system` reads only as an integer. A float, a
    /// string or a boolean is never coerced to an ordinal.
    #[test]
    fn the_system_ordinal_reads_only_an_integer() {
        let parsed = parse_batch(
            "m _ts_system=7i 1\n\
             m _ts_system=8u 1\n\
             m _ts_system=7.9 1\n\
             m _ts_system=\"7\" 1\n\
             m _ts_system=t 1\n\
             m _ts_system=18446744073709551615u 1\n\
             m v=1i 1",
        )
        .expect("valid ILP");
        let ordinals: Vec<Option<i64>> = parsed.lines().iter().map(line_system_ordinal).collect();
        assert_eq!(
            ordinals,
            vec![Some(7), Some(8), None, None, None, None, None]
        );
    }
}
