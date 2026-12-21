// SPDX-License-Identifier: BUSL-1.1

//! Join-key extraction from a planned document body.
//!
//! The body a write op carries is MessagePack at plan time (the strict
//! Binary-Tuple encoding happens in the Data Plane): a plain map, or a native
//! object `[7, {field: <tagged value>}]`. A native body reads as the plain
//! body of the same values, so one decode reaches every binding's
//! `join_column` regardless of the collection's storage mode.

use memchr::memmem;

/// Read `join_column` out of a document `value` and render it as the target
/// collection's primary-key STRING — the rendering
/// [`nodedb_types::extract_pk_value`] gives an inserted row's key, so the
/// bytes hash to the binding the target row was created under.
///
/// Returns `None` when the field is absent or null, or the body does not
/// decode: the row simply does not participate in this binding. A
/// present-but-empty string IS a join value and is returned as one — the
/// emptiness is the caller's to judge. A non-scalar value is not a key.
///
/// A repeated key resolves to its last entry.
///
/// A cheap byte pre-filter skips the decode when the column name does not occur
/// in the body at all.
pub fn join_value_from_body(value: &[u8], join_column: &str) -> Option<String> {
    memmem::find(value, join_column.as_bytes())?;
    nodedb_types::extract_pk_value(value, join_column)
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
