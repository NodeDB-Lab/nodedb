// SPDX-License-Identifier: BUSL-1.1

//! Append-only enforcement: reject UPDATE and DELETE on append-only collections.
//!
//! A hash-chained collection is refused on exactly the same terms, and with the
//! same error. Each link covers its row and its predecessor's link, so
//! `VERIFY_HASH_CHAIN` reports any rewritten or removed row as a break. An
//! admitted UPDATE or DELETE makes a legitimate write read as tampering.
//! `HASH_CHAIN` already implies `APPEND_ONLY` at DDL time, so refusing here
//! enforces an invariant the collection declared rather than inventing a new
//! one — and reusing `AppendOnlyViolation` says exactly that to the client.

use crate::bridge::envelope::ErrorCode;
use nodedb_physical::physical_plan::EnforcementOptions;

/// Whether this collection's declared options forbid mutating an existing row.
fn mutation_forbidden(opts: &EnforcementOptions) -> bool {
    opts.append_only || opts.hash_chain
}

/// Check whether an UPDATE is allowed on this collection.
///
/// For append-only (and hash-chained) collections, UPDATEs are unconditionally
/// rejected. `old_value` being `Some` means the document already exists (UPDATE
/// case).
pub fn check_point_put(
    collection: &str,
    opts: &EnforcementOptions,
    old_value: &Option<Vec<u8>>,
) -> Result<(), ErrorCode> {
    if mutation_forbidden(opts) && old_value.is_some() {
        return Err(ErrorCode::AppendOnlyViolation {
            collection: collection.to_string(),
        });
    }
    Ok(())
}

/// Check whether an UPDATE of an existing row is allowed on this collection.
///
/// The read-modify-write UPDATE path never holds the prior row as owned bytes —
/// it borrows the image it just read — so it cannot call
/// [`check_point_put`] without cloning the row purely to satisfy a signature.
/// The row is known to exist on every path that reaches this check: an UPDATE
/// that matched nothing returns before any enforcement runs.
pub fn check_point_update(collection: &str, opts: &EnforcementOptions) -> Result<(), ErrorCode> {
    if mutation_forbidden(opts) {
        return Err(ErrorCode::AppendOnlyViolation {
            collection: collection.to_string(),
        });
    }
    Ok(())
}

/// Check whether a DELETE is allowed on this collection.
///
/// For append-only (and hash-chained) collections, DELETEs are unconditionally
/// rejected.
pub fn check_point_delete(collection: &str, opts: &EnforcementOptions) -> Result<(), ErrorCode> {
    if mutation_forbidden(opts) {
        return Err(ErrorCode::AppendOnlyViolation {
            collection: collection.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "append_only_tests.rs"]
mod tests;
