// SPDX-License-Identifier: BUSL-1.1

//! The sequences a dropped collection takes with it.
//!
//! A `SERIAL` / `BIGSERIAL` column creates the sequence
//! `{collection}_{field}_seq` and records the collection on it. Ownership is
//! that record, never the name: `orders` does not own `orders_archive_id_seq`,
//! and a user can name a sequence `orders_invoice_seq`.

use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::sequence_types::StoredSequence;

/// Enumerate implicit sequences owned by `(database_id, tenant_id,
/// collection)`. Returns sequence names only.
pub fn find_implicit_sequences(
    catalog: &SystemCatalog,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    Ok(owned_by(
        catalog.load_sequences_for_tenant(database_id, tenant_id)?,
        collection,
    ))
}

/// The names in `sequences` that `collection` owns, sorted.
pub fn owned_by(sequences: Vec<StoredSequence>, collection: &str) -> Vec<String> {
    let mut names: Vec<String> = sequences
        .into_iter()
        .filter(|sequence| sequence.owned_by_collection.as_deref() == Some(collection))
        .map(|sequence| sequence.name)
        .collect();
    names.sort();
    names
}

#[cfg(test)]
#[path = "sequences_tests.rs"]
mod tests;
