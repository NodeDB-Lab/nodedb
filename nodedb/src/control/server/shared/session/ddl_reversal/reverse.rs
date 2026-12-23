// SPDX-License-Identifier: BUSL-1.1

//! The entry that removes what a create left behind.

use crate::control::catalog_entry::CatalogEntry;
use crate::types::DatabaseId;

/// The catalog entry that undoes `entry` after `finalize_pending` has
/// already applied it as a fresh `PendingDdlObject::Create`. Covers the
/// object kinds transactional DDL can buffer as a create; anything else
/// reports a typed error instead of silently doing nothing.
///
/// The reversal is proposed without a stamp, so each fenced delete targets the
/// exact incarnation the create wrote. The delete of a row with no clock names
/// the row alone: the caller checks the stored definition first.
pub(in crate::control::server::shared::session) fn reverse_create(
    entry: &CatalogEntry,
) -> crate::Result<CatalogEntry> {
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
        CatalogEntry::PutRlsPolicy(stored) => Ok(CatalogEntry::DeleteRlsPolicy {
            tenant_id: stored.tenant_id,
            collection: stored.collection.clone(),
            name: stored.name.clone(),
        }),
        CatalogEntry::PutRedactionPolicy(stored) => Ok(CatalogEntry::DeleteRedactionPolicy {
            tenant_id: stored.tenant_id,
            collection: stored.collection.clone(),
            for_role: stored.for_role.clone(),
        }),
        CatalogEntry::PutSchedule(def) => Ok(CatalogEntry::DeleteSchedule {
            database_id: DatabaseId::new(def.database_id),
            tenant_id: def.tenant_id,
            name: def.name.clone(),
        }),
        CatalogEntry::PutAlertRule(def) => Ok(CatalogEntry::DeleteAlertRule {
            database_id: def.database_id,
            tenant_id: def.tenant_id,
            name: def.name.clone(),
        }),
        other => Err(crate::Error::Internal {
            detail: format!(
                "commit compensation: no reversal defined for catalog entry kind {}",
                other.kind()
            ),
        }),
    }
}
