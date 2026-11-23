// SPDX-License-Identifier: Apache-2.0

//! Coercion of a valid-time column value to milliseconds since the epoch.

use nodedb_types::datetime::NdbDateTime;

use super::columns::ValidColumn;
use super::error::ValidTimeWriteError;
use crate::error::Result;
use crate::types_expr::SqlValue;

/// The millisecond `value` names, written to `column` of `collection`.
///
/// A BIGINT is already milliseconds. A TIMESTAMP or TIMESTAMPTZ literal and
/// an ISO-8601 string convert to the millisecond they name. Every other kind
/// is refused, NULL included.
pub(crate) fn value_to_ms(collection: &str, column: ValidColumn, value: &SqlValue) -> Result<i64> {
    let found = match value {
        SqlValue::Int(ms) => return Ok(*ms),
        SqlValue::Timestamp(at) | SqlValue::Timestamptz(at) => return Ok(at.unix_millis()),
        SqlValue::String(text) => {
            return NdbDateTime::parse(text)
                .map(|at| at.unix_millis())
                .ok_or_else(|| {
                    ValidTimeWriteError::BadTimeString {
                        collection: collection.to_string(),
                        column: column.name().to_string(),
                        text: text.clone(),
                    }
                    .into()
                });
        }
        SqlValue::Null => "NULL",
        SqlValue::Float(_) => "a float",
        SqlValue::Decimal(_) => "a decimal",
        SqlValue::Bool(_) => "a boolean",
        SqlValue::Bytes(_) => "bytes",
        SqlValue::Uuid(_) => "a UUID",
        SqlValue::Array(_) => "an array",
        SqlValue::Object(_) => "an object",
        SqlValue::Geometry(_) => "a geometry",
        SqlValue::Duration(_) => "a duration",
    };
    Err(not_a_time(collection, column, found))
}

/// The refusal of a value of kind `found` written to `column`.
pub(crate) fn not_a_time(
    collection: &str,
    column: ValidColumn,
    found: &str,
) -> crate::error::SqlError {
    ValidTimeWriteError::NotATime {
        collection: collection.to_string(),
        column: column.name().to_string(),
        found: found.to_string(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlError;

    /// `2024-01-15T00:00:00Z` in milliseconds since the Unix epoch.
    const JAN_15_MS: i64 = 1_705_276_800_000;

    #[test]
    fn a_bigint_a_timestamp_and_an_iso_string_coerce_to_ms() {
        let from = ValidColumn::From;
        assert_eq!(value_to_ms("c", from, &SqlValue::Int(7)).ok(), Some(7));
        let at = NdbDateTime::from_millis(JAN_15_MS).expect("in range");
        assert_eq!(
            value_to_ms("c", from, &SqlValue::Timestamp(at)).ok(),
            Some(JAN_15_MS)
        );
        assert_eq!(
            value_to_ms("c", from, &SqlValue::Timestamptz(at)).ok(),
            Some(JAN_15_MS)
        );
        assert_eq!(
            value_to_ms("c", from, &SqlValue::String("2024-01-15T00:00:00Z".into())).ok(),
            Some(JAN_15_MS)
        );
    }

    #[test]
    fn a_value_that_is_not_a_time_is_refused() {
        for value in [SqlValue::Null, SqlValue::Float(1.5), SqlValue::Bool(true)] {
            let err = value_to_ms("c", ValidColumn::Until, &value).expect_err("refused");
            assert!(
                matches!(
                    err,
                    SqlError::ValidTimeWrite(ValidTimeWriteError::NotATime { ref column, .. })
                        if column == "_ts_valid_until"
                ),
                "{err}"
            );
        }
        let err = value_to_ms("c", ValidColumn::From, &SqlValue::String("soon".into()))
            .expect_err("refused");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::BadTimeString { .. })
            ),
            "{err}"
        );
    }
}
