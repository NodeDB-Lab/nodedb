// SPDX-License-Identifier: BUSL-1.1

//! Read a window timestamp back from the value bytes of one sort column.
//!
//! The value encoding carries a type tag, so the reader needs no guess:
//!
//! - a number is milliseconds since the Unix epoch, whole or fractional;
//! - a string is an ISO 8601 instant;
//! - anything else, and a string that is not a date, has no timestamp.

use nodedb_types::NdbDateTime;

use super::number::SortNumber;
use super::value::{SortValue, decode};

/// A timestamp read from a sort column, in milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ColumnTimestamp {
    /// Whole milliseconds, from a whole number or an ISO 8601 string.
    Millis(i128),
    /// Fractional milliseconds, or a float past the whole-number range.
    FractionalMillis(f64),
}

/// Decode the value bytes of a timestamp column.
///
/// Returns `None` for null, bool, array, object, and a string that is not
/// ISO 8601.
pub fn decode_column_timestamp(value: &[u8]) -> Option<ColumnTimestamp> {
    match decode(value)? {
        SortValue::Number(SortNumber::Whole(ms)) => Some(ColumnTimestamp::Millis(ms)),
        SortValue::Number(SortNumber::Float(ms)) => Some(ColumnTimestamp::FractionalMillis(ms)),
        SortValue::Text(text) => NdbDateTime::parse(&text)
            .map(|instant| ColumnTimestamp::Millis(i128::from(instant.unix_millis()))),
        SortValue::Null | SortValue::Bool(_) | SortValue::Json(_) => None,
    }
}

#[cfg(test)]
#[path = "timestamp_tests.rs"]
mod tests;
