use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::database_types::DatabaseStatus;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::types::TenantId;
use crate::wal::WalManager;
use nodedb_types::{AuditDmlMode, QuotaSpec};

fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("alter.wal")).expect("open test wal"),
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
        audit_dml: AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    })
    .expect("put existing_db");
    (dir, state)
}

#[tokio::test]
async fn all_alter_database_forms_close_existence_oracle() {
    let (_dir, state) = test_state();
    let rw = AuthenticatedIdentity::new_regular(
        12,
        "rw",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    let ca = AuthenticatedIdentity::new_regular(
        13,
        "ca",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ClusterAdmin],
        None,
        DatabaseSet::All,
    );

    let ops = [
        AlterDatabaseOperation::Rename {
            new_name: "new_name".into(),
        },
        AlterDatabaseOperation::SetQuota(QuotaSpec::default()),
        AlterDatabaseOperation::SetDefault,
        AlterDatabaseOperation::SetAuditDml(AuditDmlMode::All),
        AlterDatabaseOperation::SetIdleTimeout(60),
        AlterDatabaseOperation::Materialize,
        AlterDatabaseOperation::Promote,
        AlterDatabaseOperation::MirrorResume,
        AlterDatabaseOperation::MirrorRebootstrap,
    ];

    for op in &ops {
        let e_exist = alter_database(&state, &rw, "existing_db", op)
            .await
            .expect_err("rw denied on existing");
        let e_miss = alter_database(&state, &rw, "missing_db", op)
            .await
            .expect_err("rw denied on missing");
        assert_eq!(e_exist.sqlstate, "42501", "op={op:?}");
        assert_eq!(e_miss.sqlstate, "42501", "op={op:?}");
        assert_eq!(
            e_exist.message.replace("existing_db", "X"),
            e_miss.message.replace("missing_db", "X")
        );
    }

    // ClusterAdmin cannot run owner/superuser forms on either existing or missing DBs.
    for op in [
        &AlterDatabaseOperation::Rename {
            new_name: "n2".into(),
        },
        &AlterDatabaseOperation::Promote,
        &AlterDatabaseOperation::MirrorResume,
        &AlterDatabaseOperation::MirrorRebootstrap,
    ] {
        let e_exist = alter_database(&state, &ca, "existing_db", op)
            .await
            .expect_err("ca denied on existing");
        let e_miss = alter_database(&state, &ca, "missing_db", op)
            .await
            .expect_err("ca denied on missing");
        assert_eq!(e_exist.sqlstate, "42501");
        assert_eq!(e_miss.sqlstate, "42501");
        assert_eq!(
            e_exist.message.replace("existing_db", "X"),
            e_miss.message.replace("missing_db", "X")
        );
    }

    // Superuser gets 3D000 for all missing DBs.
    let su = AuthenticatedIdentity::new_internal_service(
        1,
        "su",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    for op in &ops {
        let err = alter_database(&state, &su, "missing_db", op)
            .await
            .expect_err("su gets 3D000");
        assert_eq!(err.sqlstate, "3D000", "op={op:?} got {err:?}");
    }
}
