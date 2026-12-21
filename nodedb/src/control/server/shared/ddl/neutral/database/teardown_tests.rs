use super::*;
use crate::control::security::catalog::StoredCollection;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn collection(db: DatabaseId, tenant: u64, name: &str) -> StoredCollection {
    let mut stored = StoredCollection::stamped_for_test(tenant, name, "admin");
    stored.database_id = db;
    stored
}

/// Every collection of the database, active or soft-deleted, is purged
/// through the plan, the database goes last, and other databases are
/// untouched.
#[test]
fn plan_purges_every_collection_then_drops_the_database() {
    let (_dir, catalog) = open_catalog();
    let dropped = DatabaseId::new(1024);
    let kept = DatabaseId::new(1025);
    catalog
        .put_collection(dropped, &collection(dropped, 1, "orders"))
        .unwrap();
    let mut inactive = collection(dropped, 2, "archive");
    inactive.is_active = false;
    catalog.put_collection(dropped, &inactive).unwrap();
    catalog
        .put_collection(kept, &collection(kept, 1, "orders"))
        .unwrap();

    let plan = plan_database_teardown(&catalog, dropped).unwrap();

    let mut purged: Vec<(u64, u64, String)> = plan
        .iter()
        .filter_map(|entry| match entry {
            CatalogEntry::PurgeCollection {
                database_id,
                tenant_id,
                name,
                ..
            } => Some((*database_id, *tenant_id, name.clone())),
            _ => None,
        })
        .collect();
    purged.sort();
    assert_eq!(
        purged,
        vec![
            (1024, 1, "orders".to_string()),
            (1024, 2, "archive".to_string())
        ]
    );
    assert!(matches!(
        plan.last(),
        Some(CatalogEntry::DeleteDatabase { db_id: 1024 })
    ));
}

/// Grants on the dropped database's objects are revoked. A grant on the
/// same-name collection of another database stays.
#[test]
fn plan_revokes_grants_of_the_database_only() {
    use crate::control::security::catalog::StoredPermission;
    use crate::control::security::permission::collection_target;
    use crate::types::TenantId;

    let (_dir, catalog) = open_catalog();
    let dropped = DatabaseId::new(1024);
    let kept = DatabaseId::new(1025);
    for db in [dropped, kept] {
        catalog
            .put_permission(&StoredPermission {
                target: collection_target(db, TenantId::new(1), "orders"),
                grantee: "user:bob".into(),
                permission: "read".into(),
                granted_by: "admin".into(),
                granted_at: 0,
            })
            .unwrap();
    }

    let plan = plan_database_teardown(&catalog, dropped).unwrap();
    let revoked: Vec<&str> = plan
        .iter()
        .filter_map(|entry| match entry {
            CatalogEntry::DeletePermission { target, .. } => Some(target.as_str()),
            _ => None,
        })
        .collect();
    let expected = collection_target(dropped, TenantId::new(1), "orders");
    assert_eq!(revoked, vec![expected.as_str()]);
}

/// Every array of the database is dropped through the plan, ahead of the
/// database. An array of another database stays.
#[test]
fn plan_drops_every_array_of_the_database() {
    use crate::control::array_catalog::ArrayCatalogEntry;
    use nodedb_array::types::ArrayId;
    use nodedb_types::TenantId;

    let (_dir, catalog) = open_catalog();
    let dropped = DatabaseId::new(1024);
    let kept = DatabaseId::new(1025);
    for (db, tenant) in [(dropped, 1), (dropped, 2), (kept, 1)] {
        catalog
            .put_array(&ArrayCatalogEntry {
                array_id: ArrayId::in_database(TenantId::new(tenant), db, "grid"),
                name: "grid".to_string(),
                schema_msgpack: vec![0x90],
                schema_hash: 7,
                created_at_ms: 0,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
                modification_hlc: Hlc::ZERO,
                incarnation: nodedb_types::Hlc::ZERO,
            })
            .unwrap();
    }

    let plan = plan_database_teardown(&catalog, dropped).unwrap();

    let mut arrays: Vec<(u64, u64, &str, bool)> = plan
        .iter()
        .filter_map(|entry| match entry {
            CatalogEntry::DeleteArray {
                database_id,
                tenant_id,
                name,
                moved_to,
                ..
            } => Some((*database_id, *tenant_id, name.as_str(), moved_to.is_some())),
            _ => None,
        })
        .collect();
    arrays.sort();
    assert_eq!(
        arrays,
        vec![(1024, 1, "grid", false), (1024, 2, "grid", false)]
    );
    let last_array = plan
        .iter()
        .rposition(|entry| matches!(entry, CatalogEntry::DeleteArray { .. }))
        .unwrap();
    assert!(matches!(
        plan.last(),
        Some(CatalogEntry::DeleteDatabase { db_id: 1024 })
    ));
    assert!(last_array < plan.len() - 1);
}
