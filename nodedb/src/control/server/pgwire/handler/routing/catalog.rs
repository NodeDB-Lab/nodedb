// SPDX-License-Identifier: BUSL-1.1

//! Plan-cache freshness lookup against the local `SystemCatalog`.

use crate::control::state::SharedState;
use nodedb_types::DatabaseId;

/// Look up the current descriptor version for `id` against the
/// local `SystemCatalog`. Used by the plan cache's freshness
/// check — a cached plan is only returned when every recorded
/// `(id, version)` still matches the current catalog.
///
/// `database_id` scopes the lookup to the session's current database so
/// a plan compiled in one database is not incorrectly reused in another.
///
/// Returns `None` if the descriptor has been dropped, the
/// catalog is unavailable, or the descriptor kind is not
/// tracked. Planning records `Collection` and `Array`
/// descriptors; other kinds do not land in the plan cache.
pub(super) fn current_descriptor_version(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    id: &nodedb_cluster::DescriptorId,
) -> Option<u64> {
    if id.tenant_id != tenant_id {
        return None;
    }
    let catalog = state.credentials.catalog();
    match id.kind {
        nodedb_cluster::DescriptorKind::Collection => catalog
            .get_collection(database_id, tenant_id, &id.name)
            .ok()
            .flatten()
            .filter(|c| c.is_active)
            .map(|c| c.descriptor_version.max(1)),
        nodedb_cluster::DescriptorKind::Index => {
            Some(catalog.collection_index_epoch(database_id.as_u64(), tenant_id, &id.name))
        }
        nodedb_cluster::DescriptorKind::Array => state
            .array_catalog
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .lookup_by_name_in_database(
                nodedb_types::TenantId::new(tenant_id),
                database_id,
                &id.name,
            )
            .map(|entry| entry.catalog_version()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::catalog_entry::apply;
    use crate::control::catalog_entry::entry::CatalogEntry;
    use crate::control::planner::descriptor_set::{DescriptorVersionSet, PolicyVersions};
    use crate::control::security::catalog::{
        IndexKind, IndexRecordState, StoredCollection, StoredIndexRecord,
    };
    use crate::control::server::response_shape::schema::OutputSchema;
    use crate::control::server::shared::session::plan_cache::PlanCache;
    use nodedb_cluster::{DescriptorId, DescriptorKind};
    use nodedb_types::{Hlc, StoredVectorIndexParams};

    #[test]
    fn plan_cache_invalidates_on_create_and_drop_vector_index_apply() {
        let dir = tempfile::tempdir().unwrap();
        let wal = std::sync::Arc::new(
            crate::wal::WalManager::open_for_testing(&dir.path().join("t.wal")).unwrap(),
        );
        let (dispatcher, _) = crate::bridge::dispatch::Dispatcher::new(1, 64);
        let state = crate::control::state::SharedState::new(dispatcher, wal).unwrap();
        let db = DatabaseId::DEFAULT;
        let tenant = 1u64;
        let coll_name = "docs";

        let mut coll = StoredCollection::stamped_for_test(tenant, coll_name, "admin");
        coll.database_id = db;
        coll.descriptor_version = 1;
        apply::apply_to(
            &CatalogEntry::PutCollection(Box::new(coll)),
            state.credentials.catalog(),
        )
        .unwrap();

        let catalog = state.credentials.catalog();
        let coll_id = DescriptorId::new(db.as_u64(), tenant, DescriptorKind::Collection, coll_name);
        let idx_id = DescriptorId::new(db.as_u64(), tenant, DescriptorKind::Index, coll_name);

        let mut versions = DescriptorVersionSet::new();
        versions.record(coll_id, 1);
        versions.record_unleased(
            idx_id.clone(),
            catalog.collection_index_epoch(db.as_u64(), tenant, coll_name),
        );

        let mut cache = PlanCache::new(16);
        let sql = "SELECT * FROM docs";
        cache.put(sql, Vec::new(), versions, OutputSchema::default());
        assert!(
            cache
                .get(
                    sql,
                    |id| current_descriptor_version(&state, tenant, db, id),
                    PolicyVersions::default(),
                )
                .is_some()
        );

        // Apply CREATE VECTOR INDEX catalog entries.
        let params = StoredVectorIndexParams {
            database_id: db.as_u64(),
            tenant_id: tenant,
            collection: coll_name.to_string(),
            field_name: "emb".to_string(),
            dim: 4,
            metric: "cosine".to_string(),
            m: 16,
            ef_construction: 64,
            index_type: "hnsw".to_string(),
            pq_m: 0,
            ivf_cells: 0,
            ivf_nprobe: 0,
            modification_hlc: Hlc::new(1, 0),
        };
        apply::apply_to(
            &CatalogEntry::PutVectorIndexParams(Box::new(params)),
            catalog,
        )
        .unwrap();
        let record = StoredIndexRecord {
            database_id: db.as_u64(),
            tenant_id: tenant,
            name: "idx_docs_emb".to_string(),
            kind: IndexKind::Vector,
            collection: coll_name.to_string(),
            fields: vec!["emb".to_string()],
            state: IndexRecordState::Ready,
            is_active: true,
            analyzer: None,
            fuzzy_default: None,
        };
        apply::apply_to(&CatalogEntry::PutIndexRecord(Box::new(record)), catalog).unwrap();

        // Cached plan must miss now that the index epoch advanced.
        assert!(
            cache
                .get(
                    sql,
                    |id| current_descriptor_version(&state, tenant, db, id),
                    PolicyVersions::default(),
                )
                .is_none()
        );

        // Re-populate cache at the new epoch, then apply DROP VECTOR INDEX.
        let mut versions2 = DescriptorVersionSet::new();
        versions2.record(
            DescriptorId::new(db.as_u64(), tenant, DescriptorKind::Collection, coll_name),
            1,
        );
        versions2.record_unleased(
            idx_id,
            catalog.collection_index_epoch(db.as_u64(), tenant, coll_name),
        );
        cache.put(sql, Vec::new(), versions2, OutputSchema::default());
        assert!(
            cache
                .get(
                    sql,
                    |id| current_descriptor_version(&state, tenant, db, id),
                    PolicyVersions::default(),
                )
                .is_some()
        );

        apply::apply_to(
            &CatalogEntry::DeleteVectorIndexParams {
                database_id: db.as_u64(),
                tenant_id: tenant,
                collection: coll_name.to_string(),
                field_name: "emb".to_string(),
                target_hlc: Hlc::new(2, 0),
            },
            catalog,
        )
        .unwrap();
        apply::apply_to(
            &CatalogEntry::DeleteIndexRecord {
                database_id: db.as_u64(),
                tenant_id: tenant,
                name: "idx_docs_emb".to_string(),
                collection: coll_name.to_string(),
                kind: IndexKind::Vector,
            },
            catalog,
        )
        .unwrap();

        assert!(
            cache
                .get(
                    sql,
                    |id| current_descriptor_version(&state, tenant, db, id),
                    PolicyVersions::default(),
                )
                .is_none()
        );
    }
}
