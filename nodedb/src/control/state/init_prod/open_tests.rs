use super::*;
use crate::control::security::ratelimit::config::RateLimitConfig;
use crate::control::security::ratelimit::limiter::LoginRateLimitOutcome;

/// Build a `SharedState` via the production `open()` path with a
/// caller-supplied `AuthConfig`, so tests can observe how operator
/// config actually threads through construction.
fn open_with_auth_config(
    dir: &std::path::Path,
    auth_config: &crate::config::auth::AuthConfig,
) -> Arc<SharedState> {
    let wal_dir = dir.join("wal");
    std::fs::create_dir_all(&wal_dir).expect("create wal dir");
    let wal = Arc::new(WalManager::open_for_testing(&wal_dir).expect("open wal"));
    let (dispatcher, _) = crate::bridge::dispatch::Dispatcher::new(1, 16);
    let catalog_path = dir.join("catalog.redb");
    SharedState::open(
        DataPlaneHandles {
            dispatcher,
            quiesce: crate::bridge::quiesce::CollectionQuiesce::new(),
            array_catalog: crate::control::array_catalog::ArrayCatalog::handle(),
            system_metrics: Arc::new(crate::control::metrics::SystemMetrics::new()),
        },
        wal,
        &catalog_path,
        super::super::open_config::OpenConfig::strict(auth_config),
        TuningConfig::default(),
        false,
        crate::data::executor::core_loop::test_governor(),
    )
    .expect("open shared state")
}

#[test]
fn configured_rate_limit_is_applied_not_default() {
    let dir = tempfile::tempdir().expect("tempdir");
    // `RateLimitConfig::default()` is `enabled: false` with `default_burst:
    // 200` — a distinctive small, enabled burst here can only show up if
    // this exact config was threaded into the constructed `RateLimiter`.
    let auth_config = crate::config::auth::AuthConfig {
        rate_limit: Some(RateLimitConfig {
            enabled: true,
            default_qps: 3,
            default_burst: 3,
            ..Default::default()
        }),
        ..Default::default()
    };

    let state = open_with_auth_config(dir.path(), &auth_config);

    for i in 0..3 {
        let r = state.rate_limiter.check("u1", &[], None, "point_get", None);
        assert!(
            r.allowed,
            "request {i} should be allowed under configured burst=3"
        );
    }
    let r = state.rate_limiter.check("u1", &[], None, "point_get", None);
    assert!(
        !r.allowed,
        "4th request must be denied by the operator-configured burst=3, \
         not the hardcoded RateLimitConfig::default() burst=200"
    );
}

#[test]
fn unconfigured_rate_limit_falls_back_to_disabled_default() {
    let dir = tempfile::tempdir().expect("tempdir");
    let auth_config = crate::config::auth::AuthConfig::default();
    assert!(auth_config.rate_limit.is_none());

    let state = open_with_auth_config(dir.path(), &auth_config);

    // `RateLimitConfig::default()` has `enabled: false`, so every
    // request is admitted regardless of volume.
    for _ in 0..500 {
        let r = state.rate_limiter.check("u1", &[], None, "point_get", None);
        assert!(r.allowed);
    }
}

#[test]
fn login_capacities_still_apply_after_configured_rate_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let auth_config = crate::config::auth::AuthConfig {
        rate_limit: Some(RateLimitConfig {
            enabled: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let state = open_with_auth_config(dir.path(), &auth_config);

    // Mirrors `main_boot::shared_state`'s post-construction call.
    state.rate_limiter.set_login_capacities(5, 100);

    for _ in 0..5 {
        assert!(matches!(
            state.rate_limiter.check_login("10.0.0.9", "victim"),
            LoginRateLimitOutcome::Allowed
        ));
        state
            .rate_limiter
            .record_login_failure("10.0.0.9", "victim");
    }
    assert!(
        matches!(
            state.rate_limiter.check_login("10.0.0.9", "victim"),
            LoginRateLimitOutcome::IpExceeded { .. }
        ),
        "login brute-force capacities set via set_login_capacities must \
         still apply after threading the configured RateLimitConfig"
    );
}

#[test]
fn configured_max_connections_per_user_is_wired_into_session_registry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let auth_config = crate::config::auth::AuthConfig {
        max_connections_per_user: 2,
        ..Default::default()
    };
    let state = open_with_auth_config(dir.path(), &auth_config);
    assert_eq!(state.session_registry.per_user_cap(), 2);

    let params = crate::control::security::sessions::SessionParams {
        user_id: 7,
        username: "alice".to_string(),
        db_user: "alice".to_string(),
        peer_addr: "127.0.0.1:1".to_string(),
        protocol: "pgwire".to_string(),
        auth_method: "scram_sha_256".to_string(),
        tenant_id: 1,
        credential_version: 0,
        current_database: None,
        token_expiry_ms: None,
        api_key_id: None,
        token_claims: None,
    };
    state.session_registry.register("s1", &params).expect("s1");
    state.session_registry.register("s2", &params).expect("s2");
    let err = state
        .session_registry
        .register("s3", &params)
        .expect_err("3rd connection for user exceeds configured cap=2");
    assert!(err.is_per_user());
    assert_eq!(err.cap, 2);
}

#[test]
fn open_persists_blacklist_and_scopes_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let auth_config = crate::config::auth::AuthConfig::default();

    {
        let state = open_with_auth_config(dir.path(), &auth_config);
        state
            .blacklist
            .blacklist_user("u_persist", "spam", "admin", 0)
            .expect("blacklist user");
        state
            .blacklist
            .blacklist_ip("203.0.113.0/24", "cidr ban", "admin", 0)
            .expect("blacklist CIDR");
        state
            .scope_defs
            .define(
                "profile:read",
                vec![("read".into(), "profiles".into())],
                vec![],
                "admin",
            )
            .expect("define scope");
        state.shutdown.signal();
    }

    let reopened = open_with_auth_config(dir.path(), &auth_config);
    assert!(
        reopened.blacklist.check_user("u_persist").is_some(),
        "user ban must survive production restart"
    );
    assert!(
        reopened.blacklist.check_ip("203.0.113.99").is_some(),
        "CIDR ban must survive production restart"
    );
    assert!(
        reopened
            .scope_defs
            .scope_grants("profile:read", "read", "profiles"),
        "defined scope must survive production restart"
    );
}
