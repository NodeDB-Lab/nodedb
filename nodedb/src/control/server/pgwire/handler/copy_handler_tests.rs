use super::*;

use crate::bridge::dispatch::Dispatcher;
use crate::config::auth::AuthMode;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::wal::WalManager;

fn test_handler() -> (NodeDbPgHandler, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (NodeDbPgHandler::new(state, AuthMode::Trust), dir)
}

fn identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "copy-user",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

/// `intent_to_response` runs the blacklist and account-status check, so a
/// blacklisted client cannot run backup/restore.
#[tokio::test]
async fn intent_to_response_rejects_blacklisted_identity() {
    let (handler, _dir) = test_handler();
    let identity = identity(101);
    handler
        .state
        .blacklist
        .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
        .expect("blacklist user");

    let result = handler
        .intent_to_response(
            &identity,
            handler.session_id,
            CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(1),
            },
        )
        .await;

    assert!(
        result.is_err(),
        "a blacklisted identity must be rejected before backup/restore runs"
    );
}

/// A suspended JIT-provisioned account must not be able to run
/// backup/restore, even though this door skips the rate limiter.
#[tokio::test]
async fn intent_to_response_rejects_suspended_account() {
    let (handler, _dir) = test_handler();
    let identity = identity(102);
    handler
        .state
        .auth_users
        .upsert(crate::control::security::jit::auth_user::AuthUserRecord {
            id: crate::control::security::jit::auth_user::namespaced_auth_user_key(
                identity.tenant_id.as_u64(),
                identity.auth_user_provider(),
                &identity.user_id.to_string(),
            ),
            username: identity.username.clone(),
            email: String::new(),
            tenant_id: identity.tenant_id.as_u64(),
            provider: identity.auth_user_provider().into(),
            first_seen: 0,
            last_seen: 0,
            is_active: false,
            status: crate::control::security::auth_context::AuthStatus::Suspended,
            is_external: true,
            synced_claims: std::collections::HashMap::new(),
            escalation_suspensions: 0,
        })
        .expect("register suspended auth user");

    let result = handler
        .intent_to_response(
            &identity,
            handler.session_id,
            CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(1),
            },
        )
        .await;

    assert!(
        result.is_err(),
        "a suspended account must be rejected before backup/restore runs"
    );
}

#[test]
fn copy_fail_cancels_only_the_exact_pending_restore() {
    let state = backup::RestoreState::new();
    let first = ConnectionId::new(1).unwrap_or_else(|_| unreachable!());
    let second = ConnectionId::new(2).unwrap_or_else(|_| unreachable!());
    state.begin(
        first.get(),
        backup::RestorePending::new(1, false, false, 16, identity(1)),
    );
    state.begin(
        second.get(),
        backup::RestorePending::new(1, false, false, 16, identity(2)),
    );

    cancel_restore(&state, first);

    assert_eq!(
        state.append(first.get(), b"x"),
        Err(AppendError::NotPending)
    );
    assert!(state.append(second.get(), b"x").is_ok());
}

/// `meter_backup_restore` is called unconditionally from both the backup
/// success arm of `intent_to_response` and the restore success tail of
/// `on_copy_done` — never from an error path in either (see the source
/// above: it runs after `?` has already propagated any failure) — so
/// covering it directly here exercises the same enabled/disabled and
/// row-count behavior every call site relies on.
#[test]
fn metering_disabled_by_default_records_nothing() {
    let (handler, _dir) = test_handler();
    assert!(
        !handler.state.metering_config.enabled,
        "default is disabled"
    );
    let user = identity(1);
    let scope = RequestAuthScope::for_database(
        &user,
        handler.state.auth_stores(),
        crate::types::DatabaseId::DEFAULT,
    )
    .expect("resolve request scope");

    meter_backup_restore(&handler.state, &scope, 7, Some(42));

    assert_eq!(handler.state.usage_counter.total_tokens(), 0);
}

#[test]
fn enabled_backup_restore_records_one_event_for_the_tenant() {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let mut state = SharedState::new(dispatcher, wal).expect("construct shared state");
    // Sole owner at this point — construction below is the only clone.
    std::sync::Arc::get_mut(&mut state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;
    let handler = NodeDbPgHandler::new(state, AuthMode::Trust);
    let user = identity(1);
    let scope = RequestAuthScope::for_database(
        &user,
        handler.state.auth_stores(),
        crate::types::DatabaseId::DEFAULT,
    )
    .expect("resolve request scope");

    meter_backup_restore(&handler.state, &scope, 7, Some(42));

    let events = handler.state.usage_counter.drain();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].collection, "tenant:7");
    assert_eq!(events[0].engine, "meta");
    assert_eq!(events[0].tokens, 42);
}

#[tokio::test]
async fn intent_to_response_rejects_cross_tenant_backup_and_restore_even_with_grant() {
    let (handler, _dir) = test_handler();
    let user = identity(103);
    // Even an explicit Backup grant on tenant 2 must not let a non-superuser
    // in tenant 1 back up or restore tenant 2.
    handler
        .state
        .permissions
        .grant(
            &crate::control::security::permission::tenant_target(TenantId::new(2)),
            &format!("user:{}", user.username),
            Permission::Backup,
            "nodedb",
            None,
        )
        .expect("grant tenant backup");

    for intent in [
        CopyIntent::BackupTenant {
            tenant: CopyTenantTarget::Id(2),
        },
        CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(2),
            dry_run: false,
            force: false,
        },
    ] {
        let err = handler
            .intent_to_response(&user, handler.session_id, intent)
            .await
            .expect_err("cross-tenant backup/restore must require superuser");
        assert!(
            err.to_string().contains("another tenant require superuser"),
            "unexpected error: {err}"
        );
    }
}

fn pg_code_and_message(err: PgWireError) -> (String, String) {
    match err {
        PgWireError::UserError(info) => (info.code.clone(), info.message.clone()),
        other => panic!("expected PgWireError::UserError, got {other:?}"),
    }
}

#[tokio::test]
async fn non_superuser_by_name_matches_only_own_tenant_with_no_oracle() {
    use crate::control::security::catalog::StoredTenant;

    let (handler, _dir) = test_handler();
    let catalog = handler.state.credentials.catalog();
    for (id, name, admin) in [(1, "alpha", "alpha_admin"), (2, "beta", "beta_admin")] {
        catalog
            .put_tenant(&StoredTenant {
                tenant_id: id,
                name: name.to_string(),
                created_at: 0,
                is_active: true,
                admin_username: admin.to_string(),
            })
            .expect("put tenant");
    }
    let user = identity(104);
    handler
        .state
        .permissions
        .grant(
            &crate::control::security::permission::tenant_target(TenantId::new(2)),
            &format!("user:{}", user.username),
            Permission::Backup,
            "nodedb",
            None,
        )
        .expect("grant tenant 2 backup");

    // Foreign tenant name and unknown tenant name must produce identical
    // refusals for both backup and restore.
    let b_foreign = pg_code_and_message(
        handler
            .intent_to_response(
                &user,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Name("beta".into()),
                },
            )
            .await
            .expect_err("foreign tenant backup must fail"),
    );
    let b_unknown = pg_code_and_message(
        handler
            .intent_to_response(
                &user,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Name("nonexistent".into()),
                },
            )
            .await
            .expect_err("unknown tenant backup must fail"),
    );
    assert_eq!(b_foreign, b_unknown);
    assert_eq!(b_foreign.0, "42501");

    let r_foreign = pg_code_and_message(
        handler
            .intent_to_response(
                &user,
                handler.session_id,
                CopyIntent::RestoreTenant {
                    tenant: CopyTenantTarget::Name("beta".into()),
                    dry_run: false,
                    force: false,
                },
            )
            .await
            .expect_err("foreign tenant restore must fail"),
    );
    let r_unknown = pg_code_and_message(
        handler
            .intent_to_response(
                &user,
                handler.session_id,
                CopyIntent::RestoreTenant {
                    tenant: CopyTenantTarget::Name("nonexistent".into()),
                    dry_run: false,
                    force: false,
                },
            )
            .await
            .expect_err("unknown tenant restore must fail"),
    );
    assert_eq!(r_foreign, r_unknown);
    assert_eq!(r_foreign.0, "42501");

    // Own tenant name passes the cross-tenant gate and reaches the
    // `Permission::Backup` check (no grant on tenant 1 yet).
    let own_no_grant = pg_code_and_message(
        handler
            .intent_to_response(
                &user,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Name("alpha".into()),
                },
            )
            .await
            .expect_err("without Backup grant, own tenant backup must fail"),
    );
    assert_eq!(own_no_grant.0, "42501");
    assert!(
        own_no_grant
            .1
            .contains("BACKUP permission on the tenant required"),
        "own tenant name must resolve and hit BACKUP permission gate: {own_no_grant:?}"
    );

    // Superuser gets 42704 on unknown tenant name.
    let su = AuthenticatedIdentity::new_internal_service(
        0,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let su_unknown = pg_code_and_message(
        handler
            .intent_to_response(
                &su,
                handler.session_id,
                CopyIntent::BackupTenant {
                    tenant: CopyTenantTarget::Name("nonexistent".into()),
                },
            )
            .await
            .expect_err("superuser unknown tenant must return 42704"),
    );
    assert_eq!(su_unknown.0, "42704");
}

#[tokio::test]
async fn intent_to_response_denies_backup_and_restore_for_database_roles_and_cluster_admin() {
    let (handler, _dir) = test_handler();
    for (idx, role) in [
        Role::DatabaseOwner(crate::types::DatabaseId::DEFAULT),
        Role::DatabaseOwner(crate::types::DatabaseId::new(2)),
        Role::DatabaseEditor(crate::types::DatabaseId::DEFAULT),
        Role::DatabaseReader(crate::types::DatabaseId::DEFAULT),
        Role::ClusterAdmin,
    ]
    .into_iter()
    .enumerate()
    {
        let caller = AuthenticatedIdentity::new_regular(
            200 + idx as u64,
            format!("role_user_{idx}"),
            TenantId::new(1),
            AuthMethod::Trust,
            vec![role.clone()],
            None,
            DatabaseSet::All,
        );
        for intent in [
            CopyIntent::BackupTenant {
                tenant: CopyTenantTarget::Id(1),
            },
            CopyIntent::RestoreTenant {
                tenant: CopyTenantTarget::Id(1),
                dry_run: false,
                force: false,
            },
        ] {
            let (code, msg) = pg_code_and_message(
                handler
                    .intent_to_response(&caller, handler.session_id, intent)
                    .await
                    .expect_err("role without explicit BACKUP grant must be denied"),
            );
            assert_eq!(code, "42501", "role={role:?}");
            assert!(
                msg.contains("BACKUP permission on the tenant required"),
                "role={role:?}, msg={msg}"
            );
        }
    }
}
