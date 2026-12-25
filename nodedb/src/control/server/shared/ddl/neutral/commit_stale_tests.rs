// SPDX-License-Identifier: BUSL-1.1

//! A record that another session changes while an open transaction holds a
//! change to it. COMMIT refuses with `40001` and writes nothing back.

use std::collections::HashMap;
use std::sync::Arc;

use crate::control::cluster::test_one_node::boot;
use crate::control::security::auth_context::AuthStatus;
use crate::control::security::jit::auth_user::{AuthUserRecord, namespaced_auth_user_key};
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::session::commit_test_support::commit_buffered_ddl;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::create_race_tests::run;

/// Run `statement` in an open transaction, then `other` in another session,
/// then COMMIT. Returns the SQLSTATE of a refused COMMIT.
async fn commit_after(
    state: &Arc<SharedState>,
    statement: &str,
    other: String,
) -> Result<(), String> {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        run(state, statement).await.expect("buffer the statement");
        let peer = Arc::clone(state);
        // A new task has no open transaction.
        tokio::spawn(async move { run(&peer, &other).await })
            .await
            .expect("peer task")
            .expect("the other session commits");
        commit_buffered_ddl(state)
            .await
            .map_err(|e| DdlError::from_error(&e).sqlstate)
    })
    .await
}

fn seed_auth_user(state: &SharedState) -> String {
    let id = namespaced_auth_user_key(1, "idp", "subj");
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: id.clone(),
            username: "subj".to_string(),
            email: "subj@example.com".to_string(),
            tenant_id: 1,
            provider: "idp".to_string(),
            first_seen: 1,
            last_seen: 1,
            is_active: true,
            status: AuthStatus::Active,
            is_external: true,
            synced_claims: HashMap::from([
                ("a".to_string(), "1".to_string()),
                ("b".to_string(), "2".to_string()),
                ("c".to_string(), "3".to_string()),
            ]),
            escalation_suspensions: 0,
        })
        .expect("seed auth user");
    id
}

/// A grant revoked meanwhile stays revoked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_does_not_bring_back_a_revoked_grant() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    run(
        &state,
        "GRANT SCOPE 'reports' TO USER 'u1' EXPIRES '4000000000'",
    )
    .await
    .expect("grant");

    let committed = commit_after(
        &state,
        "RENEW SCOPE 'reports' FOR USER 'u1' EXTEND BY 1d",
        "REVOKE SCOPE 'reports' FROM USER 'u1'".to_string(),
    )
    .await;

    let left = state
        .credentials
        .catalog()
        .load_scope_grants_for("user", "u1")
        .expect("read grants");
    drop(state);
    cluster.shutdown().await;
    assert_eq!(committed, Err("40001".to_string()));
    assert!(left.is_empty(), "{left:?}");
}

/// A dropped OIDC provider stays dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_mapping_does_not_bring_back_a_dropped_provider() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in [
        "CREATE TENANT stale_tenant ID 9",
        "CREATE OIDC PROVIDER stale_idp ISSUER 'https://stale.example/' \
         JWKS_URI 'https://stale.example/jwks' AUDIENCE 'nodedb-api' TENANT 9",
    ] {
        run(&state, statement).await.expect("setup");
    }

    let committed = commit_after(
        &state,
        "ALTER OIDC PROVIDER stale_idp SET CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = 0",
        "DROP OIDC PROVIDER stale_idp".to_string(),
    )
    .await;

    let left = state
        .credentials
        .catalog()
        .get_oidc_provider("stale_idp")
        .expect("read provider");
    drop(state);
    cluster.shutdown().await;
    assert_eq!(committed, Err("40001".to_string()));
    assert!(left.is_none(), "{left:?}");
}

/// A status change does not undo a deactivation that committed meanwhile. A
/// login in between is no change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_auth_user_change_refuses_on_a_change_but_not_on_a_login() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let id = seed_auth_user(&state);
    let suspend = format!("ALTER AUTH USER '{id}' SET STATUS suspended");

    let refused = commit_after(&state, &suspend, format!("DEACTIVATE AUTH USER '{id}'")).await;
    let after_refusal = state
        .credentials
        .catalog()
        .get_auth_user(&id)
        .expect("read auth user")
        .expect("auth user");

    let after_login = conn_scope::scoped(async {
        ddl_buffer::activate();
        run(&state, &suspend).await.expect("buffer the statement");
        state.auth_users.touch(&id).expect("login");
        commit_buffered_ddl(&state)
            .await
            .map_err(|e| DdlError::from_error(&e).sqlstate)
    })
    .await;
    drop(state);
    cluster.shutdown().await;
    assert_eq!(refused, Err("40001".to_string()));
    assert!(!after_refusal.is_active, "the deactivation stays");
    assert_eq!(after_login, Ok(()));
}

/// A counter restart needs its sequence. A dropped one refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_of_a_dropped_sequence_refuses() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    run(&state, "CREATE SEQUENCE stale_seq START 1 INCREMENT 1")
        .await
        .expect("setup");

    let committed = commit_after(
        &state,
        "ALTER SEQUENCE stale_seq RESTART WITH 100",
        "DROP SEQUENCE stale_seq".to_string(),
    )
    .await;

    drop(state);
    cluster.shutdown().await;
    assert_eq!(committed, Err("40001".to_string()));
}

/// Two changes of one record in one transaction both stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_change_in_a_block_starts_from_the_first() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let id = seed_auth_user(&state);
    for statement in [
        "CREATE DATABASE stale_db",
        "CREATE TENANT stale_tenant ID 9",
        "GRANT SCOPE 'reports' TO USER 'u1' EXPIRES '4000000000'",
    ] {
        run(&state, statement).await.expect("setup");
    }
    let suspend = format!("ALTER AUTH USER '{id}' SET STATUS suspended");
    let statements = [
        "ALTER DATABASE stale_db SET QUOTA (max_qps = 10)",
        "ALTER DATABASE stale_db SET QUOTA (max_memory_bytes = 1000000)",
        "ALTER TENANT 9 SET QUOTA max_qps = 7",
        "ALTER TENANT 9 SET QUOTA max_vector_dim = 8",
        "RENEW SCOPE 'reports' FOR USER 'u1' EXTEND BY 1d",
        "RENEW SCOPE 'reports' FOR USER 'u1' EXTEND BY 1d",
        suspend.as_str(),
    ];

    let committed = conn_scope::scoped(async {
        ddl_buffer::activate();
        for statement in statements {
            run(&state, statement)
                .await
                .unwrap_or_else(|e| panic!("`{statement}`: {e}"));
        }
        commit_buffered_ddl(&state)
            .await
            .map_err(|e| DdlError::from_error(&e).sqlstate)
    })
    .await;

    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name("stale_db")
        .expect("read database")
        .expect("database");
    let database = catalog.get_database_quota(db_id).expect("read quota");
    let tenant = catalog
        .get_tenant_quota(DatabaseId::DEFAULT, TenantId::new(9))
        .expect("read quota");
    let grants = catalog
        .load_scope_grants_for("user", "u1")
        .expect("read grants");
    drop(state);
    cluster.shutdown().await;
    assert_eq!(committed, Ok(()));
    let database = database.expect("database quota");
    assert_eq!(
        (database.max_qps, database.max_memory_bytes),
        (10, 1_000_000)
    );
    let tenant = tenant.expect("tenant quota");
    assert_eq!((tenant.max_qps, tenant.max_vector_dim), (7, 8));
    assert_eq!(grants[0].expires_at, 4_000_000_000 + 2 * 86_400);
}
