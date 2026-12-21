// SPDX-License-Identifier: BUSL-1.1

//! Before-image capture and create reversal for transactional DDL
//! compensation.
//!
//! When a buffered DDL transaction finalizes and a subsequent buffered DML
//! fails to dispatch, `ddl_compensate` restores any descriptor that existed
//! before the transaction using its `before_image` captured at reserve time,
//! and reverses any newly created descriptor via [`reverse_create`].

use crate::control::catalog_entry::incarnation::target::delete_key;
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// Logical key for unversioned catalog entries whose create and delete can
/// appear in the same transaction or target an existing committed row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum UnversionedKey {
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
pub(super) fn unversioned_key(entry: &CatalogEntry) -> Option<UnversionedKey> {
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
pub(super) fn is_terminal_delete(entry: &CatalogEntry) -> bool {
    delete_key(entry).is_some()
        || matches!(
            entry,
            CatalogEntry::DeleteIndexRecord { .. }
                | CatalogEntry::DeleteOwner { .. }
                | CatalogEntry::DeleteRetentionPolicy { .. }
                | CatalogEntry::DeleteVectorModel { .. }
        )
}

/// The committed prior value for `entry`, encoded in its `CatalogDdl` shape.
/// Returns `None` when no committed row exists beforehand.
pub(super) fn committed_before_image(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<Option<Vec<u8>>> {
    let prior = match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            catalog
                .get_committed_collection(stored.database_id, stored.tenant_id, &stored.name)?
                .map(|prior| CatalogEntry::PutCollection(Box::new(prior)))
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_collection(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutCollection(Box::new(prior))),
        CatalogEntry::PutMaterializedView(stored) => catalog
            .get_committed_materialized_view(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutMaterializedView(Box::new(prior))),
        CatalogEntry::DeleteMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_materialized_view(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutMaterializedView(Box::new(prior))),
        CatalogEntry::PutFunction(stored) => catalog
            .get_committed_function_in_database(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutFunction(Box::new(prior))),
        CatalogEntry::DeleteFunction {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_function_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutFunction(Box::new(prior))),
        CatalogEntry::PutProcedure(stored) => catalog
            .get_committed_procedure_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?
            .map(|prior| CatalogEntry::PutProcedure(Box::new(prior))),
        CatalogEntry::DeleteProcedure {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_procedure_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutProcedure(Box::new(prior))),
        CatalogEntry::PutTrigger(stored) => catalog
            .get_committed_trigger_in_database(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutTrigger(Box::new(prior))),
        CatalogEntry::DeleteTrigger {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_trigger_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutTrigger(Box::new(prior))),
        CatalogEntry::PutSequence(stored) => catalog
            .get_sequence(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutSequence(Box::new(prior))),
        CatalogEntry::DeleteSequence {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_sequence(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutSequence(Box::new(prior))),
        CatalogEntry::PutContinuousAggregate(stored) => catalog
            .get_continuous_aggregate(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutContinuousAggregate(Box::new(prior))),
        CatalogEntry::DeleteContinuousAggregate {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_continuous_aggregate(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutContinuousAggregate(Box::new(prior))),
        CatalogEntry::PutIndexRecord(stored) => catalog
            .get_committed_index_record(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutIndexRecord(Box::new(prior))),
        CatalogEntry::DeleteIndexRecord {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_index_record(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutIndexRecord(Box::new(prior))),
        CatalogEntry::PutOwner(stored) => catalog
            .get_owner(
                &stored.object_type,
                stored.database_id,
                stored.tenant_id,
                &stored.object_name,
            )?
            .map(|prior| CatalogEntry::PutOwner(Box::new(prior))),
        CatalogEntry::DeleteOwner {
            object_type,
            database_id,
            tenant_id,
            object_name,
        } => catalog
            .get_owner(object_type, *database_id, *tenant_id, object_name)?
            .map(|prior| CatalogEntry::PutOwner(Box::new(prior))),
        CatalogEntry::PutRetentionPolicy(def) => catalog
            .get_retention_policy(def.database_id, def.tenant_id, &def.name)?
            .map(|prior| CatalogEntry::PutRetentionPolicy(Box::new(prior))),
        CatalogEntry::DeleteRetentionPolicy {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_retention_policy(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutRetentionPolicy(Box::new(prior))),
        CatalogEntry::PutVectorIndexParams(stored) => catalog
            .get_committed_vector_index_params(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
                &stored.field_name,
            )?
            .map(|prior| CatalogEntry::PutVectorIndexParams(Box::new(prior))),
        CatalogEntry::DeleteVectorIndexParams {
            database_id,
            tenant_id,
            collection,
            field_name,
            ..
        } => catalog
            .get_committed_vector_index_params(*database_id, *tenant_id, collection, field_name)?
            .map(|prior| CatalogEntry::PutVectorIndexParams(Box::new(prior))),
        CatalogEntry::PutVectorModel(stored) => catalog
            .get_vector_model(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
                &stored.column,
            )?
            .map(|prior| CatalogEntry::PutVectorModel(Box::new(prior))),
        CatalogEntry::DeleteVectorModel {
            database_id,
            tenant_id,
            collection,
            column,
        } => catalog
            .get_vector_model(*database_id, *tenant_id, collection, column)?
            .map(|prior| CatalogEntry::PutVectorModel(Box::new(prior))),
        _ => None,
    };
    prior.as_ref().map(catalog_entry::encode).transpose()
}

/// The catalog entry that undoes `entry` after `finalize_pending` has
/// already applied it as a fresh `PendingDdlObject::Create`. Covers the
/// object kinds transactional DDL can buffer as a create; anything else
/// reports a typed error instead of silently doing nothing.
///
/// The reversal is proposed without a stamp, so each delete targets the exact
/// incarnation the create wrote.
pub(super) fn reverse_create(entry: &CatalogEntry) -> crate::Result<CatalogEntry> {
    match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            Ok(CatalogEntry::PurgeCollection {
                database_id: stored.database_id.as_u64(),
                tenant_id: stored.tenant_id,
                name: stored.name.clone(),
                target_descriptor_version: stored.descriptor_version,
                target_hlc: stored.modification_hlc,
            })
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            descriptor_version,
            modification_hlc,
        } => Ok(CatalogEntry::PurgeCollection {
            database_id: *database_id,
            tenant_id: *tenant_id,
            name: name.clone(),
            target_descriptor_version: *descriptor_version,
            target_hlc: *modification_hlc,
        }),
        CatalogEntry::PutSequence(stored) => Ok(CatalogEntry::DeleteSequence {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            target_descriptor_version: stored.descriptor_version,
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutFunction(stored) => Ok(CatalogEntry::DeleteFunction {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            target_descriptor_version: stored.descriptor_version,
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutTrigger(stored) => Ok(CatalogEntry::DeleteTrigger {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            target_descriptor_version: stored.descriptor_version,
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutProcedure(stored) => Ok(CatalogEntry::DeleteProcedure {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            target_descriptor_version: stored.descriptor_version,
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutIndexRecord(stored) => Ok(CatalogEntry::DeleteIndexRecord {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            collection: stored.collection.clone(),
            kind: stored.kind,
        }),
        CatalogEntry::PutOwner(stored) => Ok(CatalogEntry::DeleteOwner {
            object_type: stored.object_type.clone(),
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            object_name: stored.object_name.clone(),
        }),
        CatalogEntry::PutRetentionPolicy(def) => Ok(CatalogEntry::DeleteRetentionPolicy {
            database_id: def.database_id,
            tenant_id: def.tenant_id,
            name: def.name.clone(),
            collection: def.collection.clone(),
        }),
        CatalogEntry::PutVectorIndexParams(stored) => Ok(CatalogEntry::DeleteVectorIndexParams {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            collection: stored.collection.clone(),
            field_name: stored.field_name.clone(),
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutVectorModel(stored) => Ok(CatalogEntry::DeleteVectorModel {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            collection: stored.collection.clone(),
            column: stored.column.clone(),
        }),
        CatalogEntry::PutMaterializedView(stored) => Ok(CatalogEntry::DeleteMaterializedView {
            database_id: stored.database_id,
            tenant_id: stored.tenant_id,
            name: stored.name.clone(),
            target_descriptor_version: stored.descriptor_version,
            target_hlc: stored.modification_hlc,
        }),
        CatalogEntry::PutContinuousAggregate(stored) => {
            Ok(CatalogEntry::DeleteContinuousAggregate {
                database_id: stored.database_id,
                tenant_id: stored.tenant_id,
                name: stored.name.clone(),
                target_descriptor_version: stored.descriptor_version,
                target_hlc: stored.modification_hlc,
            })
        }
        other => Err(crate::Error::Internal {
            detail: format!(
                "commit compensation: no reversal defined for catalog entry kind {}",
                other.kind()
            ),
        }),
    }
}

#[cfg(test)]
#[path = "ddl_reversal_tests.rs"]
mod tests;
