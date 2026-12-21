// SPDX-License-Identifier: BUSL-1.1

//! Apply vector model metadata and vector-index parameter entries to
//! `SystemCatalog` redb.
//!
//! Writes only. The leader resolves the duplicate index, the missing
//! collection, and every build-parameter rule before proposing, so apply runs
//! the unvalidated catalog path: a rejection here diverges a follower
//! from a statement the leader already accepted.
//!
//! Both tables describe the same object — a collection's embedding column and
//! the index built over it — so they share one apply module.

use nodedb_types::{StoredVectorIndexParams, VectorModelEntry};

use crate::control::security::catalog::{SystemCatalog, catalog_err};

/// Apply a `PutVectorModel` entry. A re-delivery rewrites the same row.
pub fn put_model(entry: &VectorModelEntry, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_vector_model(entry).map_err(|e| {
        catalog_err(
            &format!(
                "put_vector_model '{}.{}' (database {}, tenant {})",
                entry.collection, entry.column, entry.database_id, entry.tenant_id
            ),
            e,
        )
    })
}

/// Apply a `DeleteVectorModel` entry.
///
/// A missing row is not an error: the entry is idempotent under replay.
pub fn delete_model(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    column: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_vector_model(database_id, tenant_id, collection, column)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "delete_vector_model '{collection}.{column}' \
                     (database {database_id}, tenant {tenant_id})"
                ),
                e,
            )
        })
        .map(|_| ())
}

/// Apply a `PutVectorIndexParams` entry. A re-delivery rewrites the same row.
pub fn put_params(entry: &StoredVectorIndexParams, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_vector_index_params(entry).map_err(|e| {
        catalog_err(
            &format!(
                "put_vector_index_params '{}.{}'",
                entry.collection, entry.field_name
            ),
            e,
        )
    })?;
    catalog.bump_collection_index_epoch(entry.database_id, entry.tenant_id, &entry.collection);
    Ok(())
}

/// Apply a `DeleteVectorIndexParams` entry.
///
/// A missing row is not an error: the entry is idempotent under replay.
pub fn delete_params(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    field_name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_vector_index_params(database_id, tenant_id, collection, field_name)
        .map_err(|e| {
            catalog_err(
                &format!("delete_vector_index_params '{collection}.{field_name}'"),
                e,
            )
        })?;
    catalog.bump_collection_index_epoch(database_id, tenant_id, collection);
    Ok(())
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
