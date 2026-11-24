// SPDX-License-Identifier: BUSL-1.1

//! The valid time a CRDT delta names apart from its rows.
//!
//! A CRDT row body never carries `_ts_valid_from` or `_ts_valid_until`.
//! A delta names its interval beside the row: the sync envelope, or the
//! bounds of a native apply. The interval passes the rule an INSERT row
//! passes:
//! - `valid_from_ms` alone is open-ended.
//! - `valid_until_ms` alone is refused.
//! - An empty interval is refused.
//!
//! Only a bitemporal collection takes an interval. A delta that names none
//! keeps the stored interval, as an UPDATE does. A new row gets all time.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_sql::valid_time::{ValidTimeWriteError, row_interval};
use nodedb_types::columnar::schema::TS_VALID_FROM;

/// The valid-time change a delta into `collection` makes when it names
/// `valid_from_ms` and `valid_until_ms`.
///
/// Every row version the delta writes takes the interval. No bound keeps
/// the prior version's interval. A row with no prior version resolves to
/// all time, `[i64::MIN, i64::MAX)`. `bitemporal` is the collection's
/// catalog flag.
pub(crate) fn delta_valid_time(
    collection: &str,
    bitemporal: bool,
    valid_from_ms: Option<i64>,
    valid_until_ms: Option<i64>,
) -> Result<ValidTimeChange, ValidTimeWriteError> {
    let Some(interval) = row_interval(collection, valid_from_ms, valid_until_ms)? else {
        return Ok(ValidTimeChange::default());
    };
    if !bitemporal {
        return Err(ValidTimeWriteError::NotBitemporal {
            collection: collection.to_string(),
            column: TS_VALID_FROM.to_string(),
        });
    }
    let bounds =
        ValidTimeBounds::from_plan(interval.from_ms, interval.until_ms).map_err(|empty| {
            ValidTimeWriteError::EmptyInterval {
                collection: collection.to_string(),
                from_ms: empty.from_ms,
                until_ms: empty.until_ms,
            }
        })?;
    Ok(ValidTimeChange::replace_with(bounds))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_bound_keeps_the_stored_interval() {
        assert_eq!(
            delta_valid_time("c", false, None, None),
            Ok(ValidTimeChange::default())
        );
        assert_eq!(
            delta_valid_time("c", true, None, None),
            Ok(ValidTimeChange::default())
        );
    }

    #[test]
    fn a_bitemporal_collection_takes_the_interval() {
        assert_eq!(
            delta_valid_time("c", true, Some(100), Some(200)),
            Ok(ValidTimeChange {
                from_ms: Some(100),
                until_ms: Some(200)
            })
        );
        assert_eq!(
            delta_valid_time("c", true, Some(100), None),
            Ok(ValidTimeChange {
                from_ms: Some(100),
                until_ms: Some(i64::MAX)
            })
        );
    }

    #[test]
    fn an_invalid_interval_is_refused() {
        assert!(matches!(
            delta_valid_time("c", true, None, Some(200)),
            Err(ValidTimeWriteError::UntilWithoutFrom { .. })
        ));
        assert!(matches!(
            delta_valid_time("c", true, Some(200), Some(200)),
            Err(ValidTimeWriteError::EmptyInterval { .. })
        ));
        assert!(matches!(
            delta_valid_time("c", false, Some(100), Some(200)),
            Err(ValidTimeWriteError::NotBitemporal { .. })
        ));
    }
}
