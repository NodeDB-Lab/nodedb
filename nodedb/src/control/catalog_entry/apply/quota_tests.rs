use super::*;
use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::catalog_entry::{decode, encode};

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn sample_record() -> QuotaRecord {
    QuotaRecord {
        max_memory_bytes: 1_073_741_824,
        max_storage_bytes: 10_737_418_240,
        max_qps: 1000,
        max_connections: 100,
        cache_weight: 2,
        priority_class: nodedb_types::PriorityClass::Standard,
        maintenance_cpu_pct: 40,
        max_concurrent_requests: 64,
        max_vector_dim: 1536,
        max_graph_depth: 8,
        deactivated_collection_retention_days: Some(14),
        max_spill_bytes: 512 * 1024 * 1024,
    }
}

#[test]
fn put_database_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::PutDatabaseQuota {
        db_id: 7,
        record: Box::new(sample_record()),
    };
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    match decoded {
        CatalogEntry::PutDatabaseQuota { db_id, record } => {
            assert_eq!(db_id, 7);
            assert_eq!(*record, sample_record());
        }
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn delete_database_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::DeleteDatabaseQuota { db_id: 7 };
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    assert!(matches!(
        decoded,
        CatalogEntry::DeleteDatabaseQuota { db_id: 7 }
    ));
}

#[test]
fn put_tenant_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::PutTenantQuota {
        db_id: 3,
        tenant_id: 9,
        record: Box::new(sample_record()),
    };
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    match decoded {
        CatalogEntry::PutTenantQuota {
            db_id,
            tenant_id,
            record,
        } => {
            assert_eq!((db_id, tenant_id), (3, 9));
            assert_eq!(*record, sample_record());
        }
        other => panic!("unexpected variant: {}", other.kind()),
    }
}

#[test]
fn put_tenant_quota_applies_every_field() {
    let (_dir, catalog) = open_catalog();
    let entry = CatalogEntry::PutTenantQuota {
        db_id: 8,
        tenant_id: 21,
        record: Box::new(sample_record()),
    };
    crate::control::catalog_entry::apply::apply_to(&entry, &catalog).unwrap();

    let stored = catalog
        .get_tenant_quota(DatabaseId::new(8), TenantId::new(21))
        .unwrap()
        .unwrap();
    assert_eq!(stored.max_concurrent_requests, 64);
    assert_eq!(stored.max_vector_dim, 1536);
    assert_eq!(stored.max_graph_depth, 8);
    assert_eq!(stored.deactivated_collection_retention_days, Some(14));
    assert_eq!(stored, sample_record());
}

#[test]
fn delete_tenant_quota_roundtrips_through_codec() {
    let entry = CatalogEntry::DeleteTenantQuota {
        db_id: 3,
        tenant_id: 9,
    };
    let decoded = decode(&encode(&entry).unwrap()).unwrap();
    assert!(matches!(
        decoded,
        CatalogEntry::DeleteTenantQuota {
            db_id: 3,
            tenant_id: 9
        }
    ));
}

#[test]
fn apply_writes_database_quota_row() {
    let (_dir, catalog) = open_catalog();
    let entry = CatalogEntry::PutDatabaseQuota {
        db_id: 5,
        record: Box::new(sample_record()),
    };
    crate::control::catalog_entry::apply::apply_to(&entry, &catalog).unwrap();
    let stored = catalog
        .get_database_quota(DatabaseId::new(5))
        .unwrap()
        .unwrap();
    assert_eq!(stored, sample_record());

    crate::control::catalog_entry::apply::apply_to(
        &CatalogEntry::DeleteDatabaseQuota { db_id: 5 },
        &catalog,
    )
    .unwrap();
    assert!(
        catalog
            .get_database_quota(DatabaseId::new(5))
            .unwrap()
            .is_none()
    );
}

#[test]
fn apply_writes_tenant_quota_row() {
    let (_dir, catalog) = open_catalog();
    let entry = CatalogEntry::PutTenantQuota {
        db_id: 5,
        tenant_id: 11,
        record: Box::new(sample_record()),
    };
    crate::control::catalog_entry::apply::apply_to(&entry, &catalog).unwrap();
    let stored = catalog
        .get_tenant_quota(DatabaseId::new(5), TenantId::new(11))
        .unwrap()
        .unwrap();
    assert_eq!(stored, sample_record());

    crate::control::catalog_entry::apply::apply_to(
        &CatalogEntry::DeleteTenantQuota {
            db_id: 5,
            tenant_id: 11,
        },
        &catalog,
    )
    .unwrap();
    assert!(
        catalog
            .get_tenant_quota(DatabaseId::new(5), TenantId::new(11))
            .unwrap()
            .is_none()
    );
}

#[test]
fn purge_database_scope_removes_the_database_and_tenant_rows() {
    let (_dir, catalog) = open_catalog();
    let db = DatabaseId::new(9);
    let other = DatabaseId::new(10);
    catalog.write_database_quota(db, &sample_record()).unwrap();
    catalog
        .write_tenant_quota(db, TenantId::new(1), &sample_record())
        .unwrap();
    catalog
        .write_tenant_quota(other, TenantId::new(1), &sample_record())
        .unwrap();

    purge_database_scope(db.as_u64(), &catalog).expect("purge database scope");

    assert!(catalog.get_database_quota(db).unwrap().is_none());
    assert!(
        catalog
            .get_tenant_quota(db, TenantId::new(1))
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_tenant_quota(other, TenantId::new(1))
            .unwrap()
            .is_some(),
        "another database keeps its tenant quota row"
    );
}

#[test]
fn purge_database_scope_without_rows_is_a_noop() {
    let (_dir, catalog) = open_catalog();
    let db = DatabaseId::new(12);

    purge_database_scope(db.as_u64(), &catalog).expect("purge database scope");

    assert!(catalog.get_database_quota(db).unwrap().is_none());
}

#[test]
fn purge_tenant_scope_removes_that_tenant_in_every_database() {
    let (_dir, catalog) = open_catalog();
    let first = DatabaseId::new(1);
    let second = DatabaseId::new(2);
    let dropped = TenantId::new(7);
    let kept = TenantId::new(8);
    catalog
        .write_tenant_quota(first, dropped, &sample_record())
        .unwrap();
    catalog
        .write_tenant_quota(second, dropped, &sample_record())
        .unwrap();
    catalog
        .write_tenant_quota(first, kept, &sample_record())
        .unwrap();

    purge_tenant_scope(dropped.as_u64(), &catalog).expect("purge tenant scope");

    assert!(catalog.get_tenant_quota(first, dropped).unwrap().is_none());
    assert!(catalog.get_tenant_quota(second, dropped).unwrap().is_none());
    assert!(catalog.get_tenant_quota(first, kept).unwrap().is_some());
}

#[test]
fn delete_database_entry_purges_the_quota_rows() {
    let (_dir, catalog) = open_catalog();
    let db = DatabaseId::new(4);
    catalog.write_database_quota(db, &sample_record()).unwrap();
    catalog
        .write_tenant_quota(db, TenantId::new(2), &sample_record())
        .unwrap();

    crate::control::catalog_entry::apply::apply_to(
        &CatalogEntry::DeleteDatabase { db_id: db.as_u64() },
        &catalog,
    )
    .unwrap();

    assert!(catalog.get_database_quota(db).unwrap().is_none());
    assert!(
        catalog
            .get_tenant_quota(db, TenantId::new(2))
            .unwrap()
            .is_none()
    );
}

#[test]
fn delete_tenant_entry_purges_the_quota_rows() {
    let (_dir, catalog) = open_catalog();
    let db = DatabaseId::new(4);
    let tenant = TenantId::new(2);
    catalog
        .write_tenant_quota(db, tenant, &sample_record())
        .unwrap();

    crate::control::catalog_entry::apply::apply_to(
        &CatalogEntry::DeleteTenant {
            tenant_id: tenant.as_u64(),
        },
        &catalog,
    )
    .unwrap();

    assert!(catalog.get_tenant_quota(db, tenant).unwrap().is_none());
}

#[test]
fn apply_skips_validation_the_leader_already_ran() {
    let (_dir, catalog) = open_catalog();
    // cache_weight = 0 fails `QuotaRecord::validate`; apply must still write.
    let record = QuotaRecord {
        cache_weight: 0,
        ..sample_record()
    };
    put_database(6, &record, &catalog).expect("apply put_database quota");
    assert_eq!(
        catalog
            .get_database_quota(DatabaseId::new(6))
            .unwrap()
            .unwrap(),
        record
    );
}
