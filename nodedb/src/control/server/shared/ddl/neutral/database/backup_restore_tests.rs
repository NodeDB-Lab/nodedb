use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::config::server::BackupStorageSettings;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state(backup_root: Option<&std::path::Path>) -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("br.wal")).expect("open test wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let mut state = SharedState::new(dispatcher, wal).expect("shared state");
    let s = Arc::get_mut(&mut state).expect("unique state");
    s.credentials
        .catalog()
        .bootstrap_default_database()
        .expect("bootstrap default");
    s.credentials
        .catalog()
        .put_database(&DatabaseDescriptor {
            id: DatabaseId::new(2),
            name: "existing_db".into(),
            status: DatabaseStatus::Active,
            created_at_lsn: 1,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: None,
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        })
        .expect("put existing_db");
    if let Some(root) = backup_root {
        s.backup_storage = Some(Arc::new(BackupStorageSettings {
            local_root: Some(root.to_path_buf()),
            ..Default::default()
        }));
    }
    (dir, state)
}

fn regular_user(name: &str, roles: Vec<Role>, dbs: DatabaseSet) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        10,
        name,
        TenantId::new(1),
        AuthMethod::ScramSha256,
        roles,
        None,
        dbs,
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn backup_and_restore_close_database_existence_oracle() {
    let (_dir, state) = test_state(None);
    let other_owner = regular_user(
        "other_owner",
        vec![Role::DatabaseOwner(DatabaseId::new(99))],
        DatabaseSet::All,
    );
    let cluster_admin = regular_user("ca", vec![Role::ClusterAdmin], DatabaseSet::All);
    let rw = regular_user("rw", vec![Role::ReadWrite], DatabaseSet::All);

    for user in [&other_owner, &cluster_admin, &rw] {
        let b_exist = backup_database(&state, user, "existing_db", "s3://b/k.ndbb")
            .await
            .expect_err("denied");
        let b_miss = backup_database(&state, user, "missing_db", "s3://b/k.ndbb")
            .await
            .expect_err("denied");
        assert_eq!(b_exist.sqlstate, "42501");
        assert_eq!(b_miss.sqlstate, "42501");
        assert_eq!(
            b_exist.message.replace("existing_db", "X"),
            b_miss.message.replace("missing_db", "X")
        );

        let r_exist = restore_database(&state, user, "existing_db", "s3://b/k.ndbb", false, false)
            .await
            .expect_err("denied");
        let r_miss = restore_database(&state, user, "missing_db", "s3://b/k.ndbb", false, false)
            .await
            .expect_err("denied");
        assert_eq!(r_exist.sqlstate, "42501");
        assert_eq!(r_miss.sqlstate, "42501");
        assert_eq!(
            r_exist.message.replace("existing_db", "X"),
            r_miss.message.replace("missing_db", "X")
        );
    }

    let su = superuser();
    let su_backup_miss = backup_database(&state, &su, "missing_db", "s3://b/k.ndbb")
        .await
        .expect_err("missing db for superuser");
    assert_eq!(su_backup_miss.sqlstate, "3D000");

    let su_restore_uri =
        restore_database(&state, &su, "missing_db", "s3://only-bucket", false, false)
            .await
            .expect_err("superuser reaches uri parse");
    assert_eq!(su_restore_uri.sqlstate, "22023");
}

#[tokio::test]
async fn non_superuser_restore_is_scoped_to_database_namespace() {
    let backup_dir = tempfile::tempdir().expect("backup dir");
    std::fs::create_dir_all(backup_dir.path().join("nightly")).expect("nightly");
    std::fs::write(
        backup_dir.path().join("nightly/shared.ndbb"),
        b"not-a-backup",
    )
    .expect("write unscoped file");

    let (_dir, state) = test_state(Some(backup_dir.path()));
    let owner = regular_user(
        "owner2",
        vec![Role::DatabaseOwner(DatabaseId::new(2))],
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::new(2)]),
    );
    let uri = format!("file://{}/nightly/shared.ndbb", backup_dir.path().display());

    // Non-superuser resolves to `db_2/nightly/shared.ndbb`, never unscoped `nightly/shared.ndbb`.
    let owner_err = restore_database(&state, &owner, "existing_db", &uri, false, false)
        .await
        .expect_err("missing inside db_2 namespace");
    assert!(
        owner_err.message.contains("db_2/nightly/shared.ndbb"),
        "expected db_2 namespace in error, got: {}",
        owner_err.message
    );

    // Traversal/leading-slash URIs are rejected with 22023 for non-superusers.
    let bad_uri = format!("file://{}/../escape.ndbb", backup_dir.path().display());
    let uri_err = backup_database(&state, &owner, "existing_db", &bad_uri)
        .await
        .expect_err("traversal rejected");
    assert_eq!(uri_err.sqlstate, "22023");

    // Superuser keeps unscoped access and reaches envelope decryption on the root file.
    let su = superuser();
    let su_err = restore_database(&state, &su, "existing_db", &uri, false, false)
        .await
        .expect_err("unscoped file fails at envelope decrypt, not NotFound");
    assert!(
        !su_err.message.contains("db_2/"),
        "superuser must remain unscoped: {}",
        su_err.message
    );
}
