use std::collections::HashMap;

use super::*;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::security::jit::auth_user::{AuthUserRecord, namespaced_auth_user_key};
use crate::types::TenantId;

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "root",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn seed_user(
    state: &SharedState,
    tenant_id: u64,
    provider: &str,
    subj: &str,
    last_seen: u64,
) -> String {
    let id = namespaced_auth_user_key(tenant_id, provider, subj);
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: id.clone(),
            username: subj.to_string(),
            email: format!("{subj}@example.com"),
            tenant_id,
            provider: provider.to_string(),
            first_seen: last_seen,
            last_seen,
            is_active: true,
            status: AuthStatus::Active,
            is_external: true,
            synced_claims: HashMap::new(),
            escalation_suspensions: 0,
        })
        .expect("seed auth user");
    id
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_deactivate_and_purge_replicate_through_metadata_raft() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let su = superuser();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let key_t1 = seed_user(
        &cluster.state,
        1,
        "idp-a",
        "alice",
        now.saturating_sub(200_000),
    );
    let key_t2 = seed_user(&cluster.state, 2, "idp-b", "alice", now);

    // Bare ambiguous subject fails before touching Raft or local state.
    let ambiguous = handle_auth_user(
        &cluster.state,
        &su,
        &["DEACTIVATE", "AUTH", "USER", "'alice'"],
    )
    .await;
    assert!(ambiguous.is_err());

    // ALTER status to read_only replicates to both cache and redb catalog.
    handle_auth_user(
        &cluster.state,
        &su,
        &[
            "ALTER",
            "AUTH",
            "USER",
            &key_t1,
            "SET",
            "STATUS",
            "read_only",
        ],
    )
    .await
    .expect("alter auth user status");
    assert_eq!(
        cluster.state.auth_users.get_status(&key_t1),
        Some(AuthStatus::ReadOnly)
    );
    let stored_t1 = cluster
        .state
        .credentials
        .catalog()
        .get_auth_user(&key_t1)
        .expect("read catalog")
        .expect("replicated into redb");
    assert_eq!(stored_t1.status, "read_only");

    // DEACTIVATE replicates Deactivated and leaves tenant 2 untouched.
    handle_auth_user(
        &cluster.state,
        &su,
        &["DEACTIVATE", "AUTH", "USER", &key_t1],
    )
    .await
    .expect("deactivate auth user");
    assert_eq!(
        cluster.state.auth_users.get_status(&key_t1),
        Some(AuthStatus::Deactivated)
    );
    assert_eq!(
        cluster.state.auth_users.get_status(&key_t2),
        Some(AuthStatus::Active)
    );

    // PURGE replicates DeleteAuthUser to both cache and redb catalog.
    purge_auth_users(
        &cluster.state,
        &su,
        &["PURGE", "AUTH", "USERS", "INACTIVE", "FOR", "1d"],
    )
    .await
    .expect("purge auth users");
    assert!(cluster.state.auth_users.get(&key_t1).is_none());
    assert!(
        cluster
            .state
            .credentials
            .catalog()
            .get_auth_user(&key_t1)
            .expect("read catalog")
            .is_none()
    );
    assert!(cluster.state.auth_users.get(&key_t2).is_some());

    cluster.shutdown().await;
}

#[test]
fn parse_duration_secs_rejects_u64_overflow() {
    assert_eq!(parse_duration_secs("90d"), Some(90 * 86_400));
    assert_eq!(parse_duration_secs("24h"), Some(24 * 3_600));
    assert_eq!(parse_duration_secs("3600s"), Some(3_600));
    assert_eq!(parse_duration_secs("42"), Some(42));

    // Exact boundary and first overflowing values for days and hours.
    assert_eq!(
        parse_duration_secs("213503982334601d"),
        Some(213_503_982_334_601 * 86_400)
    );
    assert_eq!(parse_duration_secs("213503982334602d"), None);
    assert_eq!(parse_duration_secs("18446744073709551615d"), None);

    assert_eq!(
        parse_duration_secs("5124095576030431h"),
        Some(5_124_095_576_030_431 * 3_600)
    );
    assert_eq!(parse_duration_secs("5124095576030432h"), None);
    assert_eq!(parse_duration_secs("18446744073709551615h"), None);
}
