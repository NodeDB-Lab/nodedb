use super::*;
use crate::control::cluster::test_one_node;
use crate::control::security::scope::grant::replication::propose_grant;

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Install a grant the way a `GRANT SCOPE` statement does — through the
/// replicated propose path, so the catalog row exists too and the tests
/// can assert on durable state rather than only the in-memory map.
async fn install(state: &SharedState, params: ScopeGrantParams<'_>) {
    let stored = state
        .scope_grants
        .prepare_grant(params)
        .expect("prepare grant");
    propose_grant(state, &stored).await.expect("propose grant");
}

fn catalog_scopes(state: &SharedState) -> Vec<String> {
    state
        .credentials
        .catalog()
        .load_all_scope_grants()
        .expect("load scope grants")
        .into_iter()
        .map(|g| g.scope_name)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_grant_with_revoke_all() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let past = now_secs() - 100;
    install(
        state,
        ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at: past,
            grace_period_secs: 0,
            on_expire_action: "revoke_all",
            conditions: Vec::new(),
        },
    )
    .await;

    // Grant exists but is expired.
    assert!(
        !state
            .scope_grants
            .has_scope("u1", &["acme".into()], "pro:all")
    );

    // Process expiry — must revoke.
    process_expired_grants(state).await;

    // Grant is gone.
    assert_eq!(state.scope_grants.count(), 0);
    cluster.shutdown().await;
}

/// Why the action goes through the propose path: a
/// revoke that only cleared the in-memory map comes back at the next
/// restart, re-granting an expired scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expiry_removes_the_durable_grant() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let past = now_secs() - 100;
    install(
        state,
        ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at: past,
            grace_period_secs: 0,
            on_expire_action: "revoke_all",
            conditions: Vec::new(),
        },
    )
    .await;
    assert_eq!(catalog_scopes(state), vec!["pro:all".to_string()]);

    process_expired_grants(state).await;

    assert!(
        catalog_scopes(state).is_empty(),
        "expired grant survived in the catalog"
    );
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_grant_with_downgrade() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    let past = now_secs() - 100;
    install(
        state,
        ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at: past,
            grace_period_secs: 0,
            on_expire_action: "grant:free:basic",
            conditions: Vec::new(),
        },
    )
    .await;

    process_expired_grants(state).await;

    // pro:all is gone, free:basic exists.
    assert!(
        !state
            .scope_grants
            .has_scope("u1", &["acme".into()], "pro:all")
    );
    assert!(
        state
            .scope_grants
            .has_scope("u1", &["acme".into()], "free:basic")
    );
    // …and the swap is durable, not only in memory.
    assert_eq!(catalog_scopes(state), vec!["free:basic".to_string()]);
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grace_period_still_effective() {
    let cluster = test_one_node::boot().await;
    let state = &cluster.state;
    // Expired 10s ago but grace is 60s.
    let past = now_secs() - 10;
    install(
        state,
        ScopeGrantParams {
            scope_name: "pro:all",
            grantee_type: "org",
            grantee_id: "acme",
            granted_by: "admin",
            expires_at: past,
            grace_period_secs: 60,
            on_expire_action: "revoke_all",
            conditions: Vec::new(),
        },
    )
    .await;

    // In grace period — still effective.
    assert!(
        state
            .scope_grants
            .has_scope("u1", &["acme".into()], "pro:all")
    );

    // Process expiry — does NOT revoke (still in grace).
    process_expired_grants(state).await;
    assert_eq!(state.scope_grants.count(), 1); // Still there.
    assert_eq!(catalog_scopes(state), vec!["pro:all".to_string()]);
    cluster.shutdown().await;
}
