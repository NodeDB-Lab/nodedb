// SPDX-License-Identifier: Apache-2.0

//! The reserved temporal columns a write can name, and those it cannot.

use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};

use super::error::ValidTimeWriteError;
use crate::error::Result;

/// One of the two valid-time columns a write on a bitemporal collection sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValidColumn {
    /// `_ts_valid_from`.
    From,
    /// `_ts_valid_until`.
    Until,
}

impl ValidColumn {
    /// The valid-time column `column` names, or `None` for any other name.
    pub(crate) fn of(column: &str) -> Option<Self> {
        if column.eq_ignore_ascii_case(TS_VALID_FROM) {
            Some(Self::From)
        } else if column.eq_ignore_ascii_case(TS_VALID_UNTIL) {
            Some(Self::Until)
        } else {
            None
        }
    }

    /// The column name as the catalog spells it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::From => TS_VALID_FROM,
            Self::Until => TS_VALID_UNTIL,
        }
    }
}

/// Refuse a write to `collection` that names `column` where no write can.
///
/// `_ts_system` is refused on every collection. A valid-time column is
/// refused unless the collection is bitemporal.
pub(crate) fn check_write_column(collection: &str, bitemporal: bool, column: &str) -> Result<()> {
    if column.eq_ignore_ascii_case(TS_SYSTEM) {
        return Err(ValidTimeWriteError::SystemColumn {
            collection: collection.to_string(),
        }
        .into());
    }
    if let Some(valid) = ValidColumn::of(column)
        && !bitemporal
    {
        return Err(ValidTimeWriteError::NotBitemporal {
            collection: collection.to_string(),
            column: valid.name().to_string(),
        }
        .into());
    }
    Ok(())
}

/// Refuse a valid-time column in a write whose plan carries no interval.
///
/// `write` names the statement form or the target kind in the message.
pub(crate) fn refuse_valid_column(
    collection: &str,
    write: &'static str,
    column: &str,
) -> Result<()> {
    match ValidColumn::of(column) {
        Some(valid) => Err(ValidTimeWriteError::UnsupportedTarget {
            collection: collection.to_string(),
            column: valid.name().to_string(),
            write,
        }
        .into()),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlError;

    #[test]
    fn a_write_naming_the_system_column_is_refused_on_every_collection() {
        for bitemporal in [false, true] {
            let err = check_write_column("c", bitemporal, "_TS_SYSTEM").expect_err("refused");
            assert!(
                matches!(
                    err,
                    SqlError::ValidTimeWrite(ValidTimeWriteError::SystemColumn { ref collection })
                        if collection == "c"
                ),
                "{err}"
            );
        }
    }

    #[test]
    fn a_valid_column_needs_a_bitemporal_collection() {
        let err = check_write_column("c", false, "_ts_valid_until").expect_err("refused");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::NotBitemporal { ref column, .. })
                    if column == "_ts_valid_until"
            ),
            "{err}"
        );
        check_write_column("c", true, "_ts_valid_until").expect("bitemporal admits it");
        check_write_column("c", false, "v").expect("an ordinary column passes");
    }
}
