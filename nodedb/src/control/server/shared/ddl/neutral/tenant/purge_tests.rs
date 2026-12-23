// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};

fn db_descriptor(id: u64, name: &str) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: DatabaseId::new(id),
        name: name.to_string(),
        status: DatabaseStatus::Active,
        created_at_lsn: 1,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

#[test]
fn purge_targets_cover_every_database_and_its_collections() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    let db_a = DatabaseId::new(1024);
    let db_b = DatabaseId::new(1025);
    catalog.put_database(&db_descriptor(1024, "alpha")).unwrap();
    catalog.put_database(&db_descriptor(1025, "beta")).unwrap();

    let mut c0 = StoredCollection::stamped_for_test(7, "default_docs", "admin");
    c0.database_id = DatabaseId::DEFAULT;
    catalog.put_collection(DatabaseId::DEFAULT, &c0).unwrap();

    let mut ca = StoredCollection::stamped_for_test(7, "alpha_orders", "admin");
    ca.database_id = db_a;
    catalog.put_collection(db_a, &ca).unwrap();

    let mut other_tenant = StoredCollection::stamped_for_test(8, "foreign_orders", "admin");
    other_tenant.database_id = db_b;
    catalog.put_collection(db_b, &other_tenant).unwrap();

    // Caller runs PURGE TENANT from the default database; every live database
    // must still be targeted with its own tenant-7 collection list.
    let targets = purge_targets(&catalog, TenantId::new(7), DatabaseId::DEFAULT).expect("targets");
    assert_eq!(
        targets,
        vec![
            (DatabaseId::DEFAULT, vec!["default_docs".to_string()]),
            (db_a, vec!["alpha_orders".to_string()]),
            (db_b, Vec::new()),
        ]
    );

    let mut groups = BTreeMap::new();
    groups.insert(1, vec![0, 1]);
    groups.insert(2, vec![2, 3]);
    let entries = build_purge_entries(&targets, &groups, TenantId::new(7));
    assert_eq!(entries.len(), 6);
    let covered_dbs: BTreeSet<u64> = entries.iter().map(|e| e.database_id).collect();
    assert_eq!(covered_dbs, BTreeSet::from([0, 1024, 1025]));
}
