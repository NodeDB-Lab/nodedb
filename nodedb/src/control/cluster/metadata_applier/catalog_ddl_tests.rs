use nodedb_cluster::{MetadataApplier, MetadataEntry, encode_entry};

use super::super::test_fixture::applier_with_shared_at;
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::StoredRole;

fn put_role() -> Vec<u8> {
    catalog_entry::encode(&CatalogEntry::PutRole(Box::new(StoredRole {
        name: "auditor".into(),
        tenant_id: 1,
        parent: String::new(),
        created_at: 0,
    })))
    .unwrap()
}

fn ddl(payload: Vec<u8>) -> Vec<u8> {
    encode_entry(&MetadataEntry::CatalogDdl { payload }).unwrap()
}

/// An entry that finished its post-apply leaves no marker.
#[tokio::test(flavor = "multi_thread")]
async fn an_applied_entry_leaves_no_marker() {
    let dir = tempfile::tempdir().unwrap();
    let (applier, state) = applier_with_shared_at(dir.path(), "test.wal");
    assert_eq!(applier.apply(&[(3, ddl(put_role()))]).await, 3);
    assert_eq!(
        state.credentials.catalog().load_owed_post_apply().unwrap(),
        None
    );
}

/// A marker a crash left behind survives the restart. The entry's
/// re-delivery runs its post-apply and clears the marker.
#[tokio::test(flavor = "multi_thread")]
async fn a_marker_left_by_a_crash_is_cleared_by_the_redelivery() {
    let dir = tempfile::tempdir().unwrap();
    let payload = put_role();
    {
        let (_applier, state) = applier_with_shared_at(dir.path(), "first.wal");
        state
            .credentials
            .catalog()
            .put_owed_post_apply(5, &payload)
            .unwrap();
    }
    let (applier, state) = applier_with_shared_at(dir.path(), "second.wal");
    let catalog = state.credentials.catalog();
    assert_eq!(
        catalog.load_owed_post_apply().unwrap(),
        Some((5, payload.clone()))
    );
    assert_eq!(applier.apply(&[(5, ddl(payload))]).await, 5);
    assert_eq!(catalog.load_owed_post_apply().unwrap(), None);
    assert!(
        catalog
            .load_all_roles()
            .unwrap()
            .iter()
            .any(|role| role.name == "auditor")
    );
}
