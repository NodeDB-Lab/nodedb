// SPDX-License-Identifier: BUSL-1.1

//! Conflict-refusal and idempotent-replay unit tests for `apply::database::put`.

use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::put;
use crate::control::catalog_entry::apply::outcome::{ApplyOutcome, ApplyRefusal};
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::credential::store::CredentialStore;

fn open_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(
        CredentialStore::open(&tmp.path().join("system.redb")).expect("open credential store"),
    );
    (store, tmp)
}

fn descriptor(id: u64, name: &str) -> DatabaseDescriptor {
    DatabaseDescriptor {
        id: DatabaseId::new(id),
        name: name.to_string(),
        status: DatabaseStatus::Active,
        created_at_lsn: 10,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

#[test]
fn put_database_refuses_duplicate_name_with_different_id_and_allows_replay_and_updates() {
    let (credentials, _tmp) = open_catalog();
    let catalog = credentials.catalog();

    let first = descriptor(1024, "orders");
    assert_eq!(
        put(&first, catalog).expect("first put"),
        ApplyOutcome::Applied
    );
    assert_eq!(
        put(&first, catalog).expect("idempotent replay"),
        ApplyOutcome::Unchanged
    );

    // Same name under a different ID must be refused with CatalogConflict and
    // leave the original forward and reverse entries intact.
    let conflicting = descriptor(1025, "orders");
    assert!(matches!(
        put(&conflicting, catalog).expect("conflict returns Refused"),
        ApplyOutcome::Refused(ApplyRefusal::CatalogConflict { .. })
    ));
    assert_eq!(
        catalog.get_database_id_by_name("orders").unwrap(),
        Some(DatabaseId::new(1024))
    );
    assert!(
        catalog
            .get_database(DatabaseId::new(1025))
            .unwrap()
            .is_none()
    );

    // Updating an existing database under its own ID (ALTER DATABASE) applies.
    let mut updated = first.clone();
    updated.idle_session_timeout_secs = 120;
    assert_eq!(
        put(&updated, catalog).expect("in-place update"),
        ApplyOutcome::Applied
    );
    assert_eq!(
        catalog
            .get_database(DatabaseId::new(1024))
            .unwrap()
            .unwrap()
            .idle_session_timeout_secs,
        120
    );

    // Renaming to a free name applies and removes the old reverse mapping.
    let mut renamed = updated.clone();
    renamed.name = "orders_v2".to_string();
    assert_eq!(
        put(&renamed, catalog).expect("rename to free name"),
        ApplyOutcome::Applied
    );
    assert!(catalog.get_database_id_by_name("orders").unwrap().is_none());
    assert_eq!(
        catalog.get_database_id_by_name("orders_v2").unwrap(),
        Some(DatabaseId::new(1024))
    );
}
