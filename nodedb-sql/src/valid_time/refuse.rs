// SPDX-License-Identifier: Apache-2.0

//! Refusal of an interval a target's plan has no place for.

use super::columns::ValidColumn;
use super::error::ValidTimeWriteError;
use crate::error::Result;
use crate::types::{ValidInterval, ValidIntervalAssign};

/// The write kind a document collection refusal names. A document write
/// plan carries no interval, and its store keeps the default interval.
pub(crate) const DOCUMENT_WRITE: &str = "a write to a document collection";

/// The write kind a key-value collection refusal names.
pub(crate) const KV_WRITE: &str = "a write to a key-value collection";

/// The write kind a spatial collection refusal names. A spatial collection
/// has no valid-time columns.
pub(crate) const SPATIAL_WRITE: &str = "a write to a spatial collection";

/// The write kind a vector-primary collection refusal names.
pub(crate) const VECTOR_PRIMARY_WRITE: &str = "a write to a vector-primary collection";

/// Refuse the rows of a write through `write` to `collection` when any row
/// carries an interval.
pub(crate) fn refuse_row_intervals(
    collection: &str,
    write: &'static str,
    valid_time: &[Option<ValidInterval>],
) -> Result<()> {
    if valid_time.iter().any(Option::is_some) {
        return Err(unsupported(collection, write, ValidColumn::From));
    }
    Ok(())
}

/// Refuse a valid-time change through `write` to `collection` when it sets
/// either bound.
pub(crate) fn refuse_assign(
    collection: &str,
    write: &'static str,
    assign: &ValidIntervalAssign,
) -> Result<()> {
    match (assign.from_ms, assign.until_ms) {
        (None, None) => Ok(()),
        (Some(_), _) => Err(unsupported(collection, write, ValidColumn::From)),
        (None, Some(_)) => Err(unsupported(collection, write, ValidColumn::Until)),
    }
}

fn unsupported(
    collection: &str,
    write: &'static str,
    column: ValidColumn,
) -> crate::error::SqlError {
    ValidTimeWriteError::UnsupportedTarget {
        collection: collection.to_string(),
        column: column.name().to_string(),
        write,
    }
    .into()
}
