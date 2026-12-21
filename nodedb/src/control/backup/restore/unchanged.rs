// SPDX-License-Identifier: BUSL-1.1

//! Whether a restored collection row changes the destination's row.
//!
//! A RESTORE into a destination that already holds the backed-up collection
//! re-puts the same definition. A put bumps the descriptor version, and a
//! version bump drains every lease on the prior version. Concurrent writes
//! then wait for metadata Raft round trips for nothing. A row that changes
//! nothing skips the put, its drain and its version bump.

use crate::Error;
use crate::control::security::catalog::StoredCollection;

/// Whether `restored` equals the committed, active `existing` row in every
/// field except the ones the descriptor stamp assigns at propose time.
///
/// The stamp fields are `descriptor_version`, `constraint_version`,
/// `modification_hlc` and `incarnation`. A put onto an active row keeps that
/// row's incarnation, so a row equal in everything else leaves the catalog as
/// it is. A put onto an inactive row names a new incarnation, so it always
/// counts as a change. The rows are compared by their encoding, so a field
/// added to [`StoredCollection`] takes part without a change here.
pub(super) fn leaves_row_unchanged(
    existing: &StoredCollection,
    restored: &StoredCollection,
) -> Result<bool, Error> {
    if !existing.is_active {
        return Ok(false);
    }
    let mut stamped = restored.clone();
    stamped.descriptor_version = existing.descriptor_version;
    stamped.constraint_version = existing.constraint_version;
    stamped.modification_hlc = existing.modification_hlc;
    stamped.incarnation = existing.incarnation;
    Ok(encode(existing)? == encode(&stamped)?)
}

fn encode(row: &StoredCollection) -> Result<Vec<u8>, Error> {
    zerompk::to_msgpack_vec(row).map_err(|e| Error::Internal {
        detail: format!("restore: encode catalog row of '{}': {e}", row.name),
    })
}

#[cfg(test)]
#[path = "unchanged_tests.rs"]
mod tests;
