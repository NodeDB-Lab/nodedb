// SPDX-License-Identifier: BUSL-1.1

//! Logical keys of the catalog entries `RowKey` does not name.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::incarnation::target::delete_key;

/// Logical key for unversioned catalog entries whose create and delete can
/// appear in the same transaction or target an existing committed row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::control::server::shared::session) enum UnversionedKey {
    IndexRecord {
        database_id: u64,
        tenant_id: u64,
        name: String,
    },
    Owner {
        object_type: String,
        database_id: u64,
        tenant_id: u64,
        object_name: String,
    },
    RetentionPolicy {
        database_id: u64,
        tenant_id: u64,
        name: String,
    },
    VectorModel {
        database_id: u64,
        tenant_id: u64,
        collection: String,
        column: String,
    },
}

/// Extract an unversioned logical key for catalog entries not covered by
/// `incarnation::target::RowKey`.
pub(in crate::control::server::shared::session) fn unversioned_key(
    entry: &CatalogEntry,
) -> Option<UnversionedKey> {
    Some(match entry {
        CatalogEntry::PutIndexRecord(stored) => UnversionedKey::IndexRecord {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
        },
        CatalogEntry::DeleteIndexRecord {
            database_id,
            tenant_id,
            name,
            ..
        } => UnversionedKey::IndexRecord {
            database_id: *database_id,
            tenant_id: *tenant_id,
            name: name.clone(),
        },
        CatalogEntry::PutOwner(stored) => UnversionedKey::Owner {
            object_type: stored.object_type.clone(),
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            object_name: stored.object_name.clone(),
        },
        CatalogEntry::DeleteOwner {
            object_type,
            database_id,
            tenant_id,
            object_name,
        } => UnversionedKey::Owner {
            object_type: object_type.clone(),
            database_id: *database_id,
            tenant_id: *tenant_id,
            object_name: object_name.clone(),
        },
        CatalogEntry::PutRetentionPolicy(def) => UnversionedKey::RetentionPolicy {
            database_id: def.database_id,
            tenant_id: def.tenant_id,
            name: def.name.clone(),
        },
        CatalogEntry::DeleteRetentionPolicy {
            database_id,
            tenant_id,
            name,
            ..
        } => UnversionedKey::RetentionPolicy {
            database_id: *database_id,
            tenant_id: *tenant_id,
            name: name.clone(),
        },
        CatalogEntry::PutVectorModel(stored) => UnversionedKey::VectorModel {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            collection: stored.collection.clone(),
            column: stored.column.clone(),
        },
        CatalogEntry::DeleteVectorModel {
            database_id,
            tenant_id,
            collection,
            column,
        } => UnversionedKey::VectorModel {
            database_id: *database_id,
            tenant_id: *tenant_id,
            collection: collection.clone(),
            column: column.clone(),
        },
        _ => return None,
    })
}

/// True when `entry` is a delete that leaves no row behind after finalize, so
/// a descriptor with no committed prior (`before_image: None`) needs no
/// compensation reversal.
pub(in crate::control::server::shared::session) fn is_terminal_delete(
    entry: &CatalogEntry,
) -> bool {
    delete_key(entry).is_some()
        || matches!(
            entry,
            CatalogEntry::DeleteIndexRecord { .. }
                | CatalogEntry::DeleteOwner { .. }
                | CatalogEntry::DeleteRetentionPolicy { .. }
                | CatalogEntry::DeleteVectorModel { .. }
        )
}
