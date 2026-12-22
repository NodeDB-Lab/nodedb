use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("drop.wal")).expect("open test wal"),
    );
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let cat = state.credentials.catalog();
    cat.bootstrap_default_database().expect("bootstrap default");
    cat.put_database(&DatabaseDescriptor {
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
    (dir, state)
}

#[tokio::test]
async fn drop_database_gates_before_default_if_exists_or_3d000() {
    let (_dir, state) = test_state();
    let owner = AuthenticatedIdentity::new_regular(
        11,
        "owner2",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::DatabaseOwner(DatabaseId::new(2)), Role::ClusterAdmin],
        None,
        DatabaseSet::All,
    );

    for if_exists in [false, true] {
        let err_exist = drop_database(&state, &owner, "existing_db", if_exists, false)
            .await
            .expect_err("non-superuser denied");
        let err_miss = drop_database(&state, &owner, "missing_db", if_exists, false)
            .await
            .expect_err("non-superuser denied even with IF EXISTS");
        let err_default = drop_database(&state, &owner, "default", if_exists, false)
            .await
            .expect_err("non-superuser denied on default");
        assert_eq!(err_exist.sqlstate, "42501");
        assert_eq!(err_miss.sqlstate, "42501");
        assert_eq!(err_default.sqlstate, "42501");
        assert_eq!(
            err_exist.message.replace("existing_db", "X"),
            err_miss.message.replace("missing_db", "X")
        );
        assert_eq!(
            err_exist.message.replace("existing_db", "X"),
            err_default.message.replace("default", "X")
        );
    }

    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let su_miss = drop_database(&state, &su, "missing_db", false, false)
        .await
        .expect_err("superuser sees 3D000");
    assert_eq!(su_miss.sqlstate, "3D000");
    assert!(
        drop_database(&state, &su, "missing_db", true, false)
            .await
            .is_ok()
    );
    let su_default = drop_database(&state, &su, "default", false, false)
        .await
        .expect_err("superuser sees immutable default rejection");
    assert_eq!(su_default.sqlstate, "0A000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_database_rechecks_arrays_and_live_clones_inside_batch_lock() {
    use crate::control::array_catalog::ArrayCatalogEntry;
    use crate::control::cluster::test_one_node::boot;
    use crate::control::server::shared::ddl::neutral::database::create::create_database;
    use nodedb_array::types::ArrayId;
    use nodedb_types::Hlc;

    let cluster = boot().await;
    let state = &cluster.state;
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    create_database(state, &su, "array_db", false, &[])
        .await
        .expect("create array_db");
    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name("array_db")
        .unwrap()
        .expect("array_db id");
    catalog
        .put_array(&ArrayCatalogEntry {
            array_id: ArrayId::in_database(TenantId::new(1), db_id, "grid"),
            name: "grid".to_string(),
            schema_msgpack: vec![0x90],
            schema_hash: 7,
            created_at_ms: 0,
            prefix_bits: 8,
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
            modification_hlc: Hlc::ZERO,
            incarnation: Hlc::ZERO,
        })
        .expect("seed array");

    let err = drop_database(state, &su, "array_db", false, false)
        .await
        .expect_err("non-cascade DROP DATABASE must refuse while array exists");
    assert_eq!(err.sqlstate, "2BP01");
    assert!(catalog.get_database(db_id).unwrap().is_some());

    // Live clone child check also fires inside the batch lock.
    let child_id = DatabaseId::new(9999);
    catalog
        .put_database(&DatabaseDescriptor {
            id: child_id,
            name: "array_db_clone".into(),
            status: DatabaseStatus::Cloning,
            created_at_lsn: 1,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: None,
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        })
        .expect("seed clone descriptor");
    catalog
        .add_clone_child(db_id, child_id)
        .expect("seed clone edge");
    assert!(
        refuse_if_live_clone_children(catalog, db_id, "array_db", &[])
            .expect("check")
            .is_err()
    );
    assert!(
        refuse_if_live_clone_children(catalog, db_id, "array_db", &[child_id])
            .expect("check")
            .is_ok(),
        "a clone CASCADE materialized does not refuse the drop"
    );
    catalog
        .remove_clone_child(db_id, child_id)
        .expect("clear clone edge");
    catalog
        .delete_database(child_id)
        .expect("clear clone descriptor");

    drop_database(state, &su, "array_db", false, true)
        .await
        .expect("CASCADE drop succeeds");
    assert!(catalog.get_database(db_id).unwrap().is_none());
    cluster.shutdown().await;
}
