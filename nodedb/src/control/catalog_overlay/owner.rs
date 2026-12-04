// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for object ownership (`PermissionStore::get_owner`).
//!
//! `PermissionStore.owners` only receives updates after COMMIT (`post_apply`),
//! so an owner check inside the same transaction that created, reassigned, or
//! dropped an object misses buffered `PutOwner` / `DeleteOwner` entries and
//! parent-replicated descriptors. Replaying buffered entries over the
//! committed owner keeps intra-transaction CREATE -> ALTER/DROP checks accurate.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::auth_types::object_type;

fn targets(
    entry: &CatalogEntry,
    obj_type: &str,
    database_id: u64,
    tenant_id: u64,
    object_name: &str,
) -> bool {
    match entry {
        CatalogEntry::PutOwner(stored) => {
            stored.object_type == obj_type
                && stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.object_name == object_name
        }
        CatalogEntry::DeleteOwner {
            object_type: entry_type,
            database_id: entry_db,
            tenant_id: entry_tenant,
            object_name: entry_name,
        } => {
            entry_type == obj_type
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && entry_name == object_name
        }
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            obj_type == object_type::COLLECTION
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::PurgeCollection {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::COLLECTION
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutMaterializedView(stored) => {
            obj_type == object_type::MATERIALIZED_VIEW
                && stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteMaterializedView {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::MATERIALIZED_VIEW
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutStreamingMaterializedView(stored) => {
            obj_type == object_type::STREAMING_MATERIALIZED_VIEW
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
        } => {
            obj_type == object_type::STREAMING_MATERIALIZED_VIEW
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutContinuousAggregate(stored) => {
            obj_type == object_type::CONTINUOUS_AGGREGATE
                && stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteContinuousAggregate {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::CONTINUOUS_AGGREGATE
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutSequence(stored) => {
            obj_type == object_type::SEQUENCE
                && stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteSequence {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::SEQUENCE
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutFunction(stored) => {
            obj_type == object_type::FUNCTION
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteFunction {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::FUNCTION
                && entry_db.as_u64() == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutProcedure(stored) => {
            obj_type == object_type::PROCEDURE
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteProcedure {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::PROCEDURE
                && entry_db.as_u64() == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutTrigger(stored) => {
            obj_type == object_type::TRIGGER
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteTrigger {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::TRIGGER
                && entry_db.as_u64() == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutSchedule(stored) => {
            obj_type == object_type::SCHEDULE
                && stored.database_id == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteSchedule {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
        } => {
            obj_type == object_type::SCHEDULE
                && entry_db.as_u64() == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        CatalogEntry::PutChangeStream(stored) => {
            obj_type == object_type::CHANGE_STREAM
                && stored.database_id.as_u64() == database_id
                && stored.tenant_id == tenant_id
                && stored.name == object_name
        }
        CatalogEntry::DeleteChangeStream {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name,
            ..
        } => {
            obj_type == object_type::CHANGE_STREAM
                && *entry_db == database_id
                && *entry_tenant == tenant_id
                && name == object_name
        }
        _ => false,
    }
}

fn step(current: Option<String>, entry: &CatalogEntry) -> Option<String> {
    match entry {
        CatalogEntry::PutOwner(stored) => Some(stored.owner_username.clone()),
        CatalogEntry::PutCollection(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutCollectionIfAbsent(stored) => {
            Some(current.unwrap_or_else(|| stored.owner.clone()))
        }
        CatalogEntry::PutMaterializedView(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutStreamingMaterializedView(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutContinuousAggregate(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutSequence(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutFunction(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutProcedure(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutTrigger(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutSchedule(stored) => Some(stored.owner.clone()),
        CatalogEntry::PutChangeStream(stored) => Some(stored.owner.clone()),
        CatalogEntry::DeleteOwner { .. }
        | CatalogEntry::PurgeCollection { .. }
        | CatalogEntry::DeleteMaterializedView { .. }
        | CatalogEntry::DeleteStreamingMaterializedView { .. }
        | CatalogEntry::DeleteContinuousAggregate { .. }
        | CatalogEntry::DeleteSequence { .. }
        | CatalogEntry::DeleteFunction { .. }
        | CatalogEntry::DeleteProcedure { .. }
        | CatalogEntry::DeleteTrigger { .. }
        | CatalogEntry::DeleteSchedule { .. }
        | CatalogEntry::DeleteChangeStream { .. } => None,
        _ => current,
    }
}

/// Resolve an object's owner through this connection's uncommitted DDL.
pub fn resolve_owner(
    object_type: &str,
    database_id: u64,
    tenant_id: u64,
    object_name: &str,
    committed: Option<String>,
) -> Option<String> {
    super::core::resolve(
        committed,
        |entry| targets(entry, object_type, database_id, tenant_id, object_name),
        step,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::catalog::StoredOwner;
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};

    #[tokio::test]
    async fn buffered_owner_create_and_drop_are_visible_in_txn() {
        conn_scope::scoped(async {
            ddl_buffer::activate();
            assert_eq!(resolve_owner("spatial_index", 0, 1, "idx", None), None);
            assert!(ddl_buffer::try_buffer(CatalogEntry::PutOwner(Box::new(
                StoredOwner {
                    database_id: 0,
                    object_type: "spatial_index".into(),
                    object_name: "idx".into(),
                    tenant_id: 1,
                    owner_username: "alice".into(),
                }
            ))));
            assert_eq!(
                resolve_owner("spatial_index", 0, 1, "idx", None),
                Some("alice".to_string())
            );
            assert!(ddl_buffer::try_buffer(CatalogEntry::DeleteOwner {
                object_type: "spatial_index".into(),
                database_id: 0,
                tenant_id: 1,
                object_name: "idx".into(),
            }));
            assert_eq!(resolve_owner("spatial_index", 0, 1, "idx", None), None);
        })
        .await;
    }
}
