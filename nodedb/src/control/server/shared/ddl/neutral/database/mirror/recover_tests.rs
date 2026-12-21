use nodedb_types::{MirrorFailure, MirrorMode, MirrorOrigin};

use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::session::{conn_scope, ddl_buffer};
use crate::types::TenantId;

const MIRROR_DB: u64 = 1041;

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn mirror_desc(name: &str, mirror_status: MirrorStatus) -> DatabaseDescriptor {
    let status = match mirror_status {
        MirrorStatus::Promoted => DatabaseStatus::Active,
        _ => DatabaseStatus::Mirroring,
    };
    DatabaseDescriptor {
        id: DatabaseId::new(MIRROR_DB),
        name: name.to_string(),
        status,
        created_at_lsn: 0,
        quota_ref: 0,
        parent_clone: None,
        mirror_origin: Some(MirrorOrigin {
            source_cluster: "src".to_string(),
            source_database: DatabaseId::new(10),
            source_database_name: "orders".to_string(),
            mode: MirrorMode::Async,
            status: mirror_status,
        }),
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rebootstrap_rechecks_failed_status_and_rejects_non_failed_and_txn() {
    let cluster = boot().await;
    let state = std::sync::Arc::clone(&cluster.state);
    let db_id = DatabaseId::new(MIRROR_DB);
    let identity = superuser();

    // Seed a mirror DB in Following state with a collection.
    propose_catalog_entry_async(
        &state,
        &CatalogEntry::PutDatabase(Box::new(mirror_desc(
            "mirror_recovery_test",
            MirrorStatus::Following,
        ))),
    )
    .await
    .expect("put mirror db");
    let mut coll = StoredCollection::stamped_for_test(1, "docs", "nodedb");
    coll.database_id = db_id;
    crate::control::catalog_entry::apply::apply_to(
        &CatalogEntry::PutCollection(Box::new(coll)),
        state.credentials.catalog(),
    )
    .expect("seed collection");

    // Rebootstrap inside explicit transaction must refuse cleanly with 0A000.
    let in_txn_err = conn_scope::scoped(async {
        ddl_buffer::activate();
        let err = rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
            .await
            .expect_err("rebootstrap in txn must fail");
        ddl_buffer::discard();
        err
    })
    .await;
    assert_eq!(in_txn_err.sqlstate, "0A000");

    // Rebootstrap while Following must refuse with 55000 and keep collections intact.
    let err = rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
        .await
        .expect_err("following mirror must refuse rebootstrap");
    assert_eq!(err.sqlstate, "55000");
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(db_id, 1, "docs")
            .expect("read coll")
            .is_some()
    );

    // Transition mirror to Failed and run rebootstrap -> succeeds and clears objects + cut state.
    propose_catalog_entry_async(
        &state,
        &CatalogEntry::StepMirrorStatus {
            database_id: MIRROR_DB,
            step: MirrorStatusStep::Fail {
                failure: MirrorFailure::SourceDropped,
            },
        },
    )
    .await
    .expect("fail mirror");

    rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
        .await
        .expect("failed mirror rebootstraps");
    let after = state
        .credentials
        .catalog()
        .get_database(db_id)
        .expect("read db")
        .expect("db exists")
        .mirror_origin
        .expect("origin");
    assert!(matches!(after.status, MirrorStatus::Bootstrapping { .. }));
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(db_id, 1, "docs")
            .expect("read coll")
            .is_none_or(|c| !c.is_active)
    );

    cluster.shutdown().await;
}
