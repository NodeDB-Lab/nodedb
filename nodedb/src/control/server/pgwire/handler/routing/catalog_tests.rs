use super::*;
use crate::control::catalog_entry::apply;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::planner::descriptor_set::{
    DescriptorStamp, DescriptorVersionSet, PolicyVersions,
};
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
    let coll_stamp = current_descriptor_version(&state, tenant, db, &coll_id)
        .expect("collection descriptor stamp");
    versions.record(coll_id.clone(), coll_stamp);
    versions.record_unleased(
        idx_id.clone(),
        DescriptorStamp::version_only(catalog.collection_index_epoch(
            db.as_u64(),
            tenant,
            coll_name,
        )),
    );

    let mut cache = PlanCache::new(16);
    let sql = "SELECT * FROM docs";
    cache.put(
        db,
        nodedb_types::TenantId::new(tenant),
        sql,
        Vec::new(),
        versions,
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                db,
                nodedb_types::TenantId::new(tenant),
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
                db,
                nodedb_types::TenantId::new(tenant),
                sql,
                |id| current_descriptor_version(&state, tenant, db, id),
                PolicyVersions::default(),
            )
            .is_none()
    );

    // Re-populate cache at the new epoch, then apply DROP VECTOR INDEX.
    let mut versions2 = DescriptorVersionSet::new();
    let coll_stamp2 = current_descriptor_version(&state, tenant, db, &coll_id)
        .expect("collection descriptor stamp");
    versions2.record(coll_id, coll_stamp2);
    versions2.record_unleased(
        idx_id,
        DescriptorStamp::version_only(catalog.collection_index_epoch(
            db.as_u64(),
            tenant,
            coll_name,
        )),
    );
    cache.put(
        db,
        nodedb_types::TenantId::new(tenant),
        sql,
        Vec::new(),
        versions2,
        OutputSchema::default(),
    );
    assert!(
        cache
            .get(
                db,
                nodedb_types::TenantId::new(tenant),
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
                db,
                nodedb_types::TenantId::new(tenant),
                sql,
                |id| current_descriptor_version(&state, tenant, db, id),
                PolicyVersions::default(),
            )
            .is_none()
    );
}
