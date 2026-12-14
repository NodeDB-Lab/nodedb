// SPDX-License-Identifier: BUSL-1.1

//! [`check_request_admission`] — the single composed entry point for the
//! blacklist, account-status, and rate-limit guards.
//!
//! `guards.rs` defines the individual primitives; this module composes them
//! in the order every transport needs, so no call site can apply them out of
//! order or forget one.

use nodedb_types::DatabaseId;

use crate::control::security::ratelimit::limiter::RateLimitResult;
use crate::control::security::request_scope::ClientRequestScope;
use crate::control::state::SharedState;

use super::guards::{check_blacklist, check_rate_limit, check_risk};
use super::status_guards::{check_account_status_for_operation, check_api_key_scope_admission};

fn record_admitted_peer(
    state: &SharedState,
    scope: &crate::control::security::request_scope::RequestAuthScope<'_>,
    peer_addr: &str,
) {
    if let Some(client_ip) = crate::control::security::risk::client_ip_from_peer(peer_addr) {
        state
            .risk_scorer
            .record_admitted_ip(&scope.auth().id, &client_ip);
    }
    state
        .database_metrics
        .record_tenant_qps(scope.database_id(), scope.identity().tenant_id.as_u64());
}

/// Run the full request-admission gate: internal-service exemption,
/// blacklist, account status, API key scopes, risk, then rate limit.
pub fn check_request_admission(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
    operation: &str,
) -> crate::Result<Option<RateLimitResult>> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(None);
    }

    let database_id: DatabaseId = scope.database_id();
    super::admitted_database::note(database_id);
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(
        state,
        scope.identity(),
        scope.auth(),
        peer_addr,
        operation,
    )?;
    check_api_key_scope_admission(scope.identity(), operation)?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    let result = check_rate_limit(
        state,
        scope.identity(),
        scope.auth(),
        operation,
        database_id,
    )?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(Some(result))
}

/// Run the blacklist + account-status + risk guards without rate limiting.
pub fn check_blacklist_and_status(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
) -> crate::Result<()> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(());
    }

    super::admitted_database::note(scope.database_id());
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(
        state,
        scope.identity(),
        scope.auth(),
        peer_addr,
        "admit_door",
    )?;
    check_api_key_scope_admission(scope.identity(), "admit_door")?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(())
}

/// Enforce write-capable status (`Active` only) and API-key write scopes along with
/// blacklist, account status, and risk guards (for non-rate-limited mutating doors).
pub fn check_write_admission(
    state: &SharedState,
    request: &ClientRequestScope<'_, '_>,
) -> crate::Result<()> {
    let scope = request.scope();
    let peer_addr = request.peer_addr();
    if scope.identity().is_internal_service() {
        return Ok(());
    }

    super::admitted_database::note(scope.database_id());
    check_blacklist(state, scope.identity(), peer_addr)?;
    super::lockdown_guard::check_lockdown(state, scope.identity(), peer_addr)?;
    check_account_status_for_operation(state, scope.identity(), scope.auth(), peer_addr, "write")?;
    check_api_key_scope_admission(scope.identity(), "write")?;
    check_risk(state, scope.identity(), scope.auth(), peer_addr)?;

    record_admitted_peer(state, scope, peer_addr);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::auth_context::AuthStatus;
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    use crate::control::security::request_scope::RequestAuthScope;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    use super::*;

    /// Returns the state plus the backing `TempDir` guard — the caller must
    /// keep the guard alive for as long as `state` is in use, or the WAL's
    /// backing file is removed out from under it.
    async fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    /// Same as [`test_state`] but with risk scoring built from `risk_config`
    /// instead of the disabled default.
    async fn test_state_with_risk(
        risk_config: crate::control::security::risk::RiskConfig,
    ) -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new_with_risk_config(dispatcher, wal, risk_config)
            .expect("construct shared state");
        (state, dir)
    }

    fn regular_identity(user_id: u64, auth_method: AuthMethod) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            user_id,
            "regular-user",
            TenantId::new(1),
            auth_method,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    }

    /// `new_internal_service` is crate-private; tests reach it exactly the
    /// way `authenticated.rs`'s own test module does.
    fn internal_service_identity(user_id: u64) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            user_id,
            "internal-service",
            TenantId::new(1),
            vec![],
            false,
            None,
            AuthenticatedIdentity::default_database_set(false),
        )
    }

    #[tokio::test]
    async fn internal_service_identity_short_circuits_even_when_blacklisted() {
        let (state, _dir) = test_state().await;
        let identity = internal_service_identity(9001);
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1",
        )
        .expect("resolve client request scope");

        let result = check_request_admission(&state, &request, "point_get")
            .expect("internal-service identity must never be blocked");
        assert!(
            result.is_none(),
            "internal-service identity must short-circuit with Ok(None)"
        );
    }

    #[tokio::test]
    async fn regular_identity_is_blocked_when_blacklisted() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9002, AuthMethod::ScramSha256);
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1",
        )
        .expect("resolve client request scope");

        let result = check_request_admission(&state, &request, "point_get");
        assert!(
            result.is_err(),
            "blacklisted regular identity must be rejected"
        );
    }

    /// Security-critical: `AuthMethod::Trust` alone must never confer
    /// exemption. `trust_identity` / `configured_trust_identity` build real
    /// external identities with `AuthMethod::Trust` for servers running in
    /// trust-auth mode — if the wrapper exempted on `auth_method ==
    /// AuthMethod::Trust` instead of the dedicated `is_internal_service`
    /// flag, every trust-mode external client would silently bypass
    /// blacklist and rate-limit enforcement. A `new_regular` identity
    /// carrying `AuthMethod::Trust` is exactly that shape, built through the
    /// normal external-identity constructor (not `new_internal_service`), so
    /// `is_internal_service()` is `false` and the guards must still apply.
    #[tokio::test]
    async fn trust_auth_method_alone_does_not_exempt_from_guards() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9003, AuthMethod::Trust);
        assert!(!identity.is_internal_service());
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1",
        )
        .expect("resolve client request scope");

        let result = check_request_admission(&state, &request, "point_get");
        assert!(
            result.is_err(),
            "a trust-mode identity built via the normal external path must not be exempt"
        );
    }

    #[tokio::test]
    async fn suspended_account_is_rejected_at_status_check() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9004, AuthMethod::ScramSha256);

        // `RequestAuthScope` has no public `auth_mut()`, so a pre-suspended
        // `AuthContext` must be built directly and adopted through the
        // builder rather than mutated after the fact.
        let mut ctx = crate::control::security::auth_context::AuthContext::from_identity(
            &identity,
            "s_test_suspended".into(),
        );
        ctx.status = AuthStatus::Suspended;
        let request = RequestAuthScope::builder(&identity, state.auth_stores())
            .with_session_database(Some(DatabaseId::DEFAULT))
            .with_adopted_auth_context(ctx)
            .build_for_client("127.0.0.1")
            .expect("resolve client request scope");

        let result = check_request_admission(&state, &request, "point_get");
        assert!(result.is_err(), "suspended account must be rejected");
    }

    #[tokio::test]
    async fn happy_path_returns_rate_limit_result() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9005, AuthMethod::ScramSha256);
        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1",
        )
        .expect("resolve client request scope");

        let result = check_request_admission(&state, &request, "point_get")
            .expect("non-blacklisted, active, unthrottled request must be admitted");
        assert!(
            result.is_some(),
            "checked path must report Some(rate limit result)"
        );
    }

    // ── Risk gate. Scoring is stamped by the scope builder from the real
    //    peer address; admission turns the decision into a refusal. ───────

    use crate::control::security::risk::RiskConfig;

    fn risk_config(enabled: bool, allow: f64, deny: f64) -> RiskConfig {
        RiskConfig {
            enabled,
            allow_threshold: allow,
            deny_threshold: deny,
            ..Default::default()
        }
    }

    fn scoped<'a, 'p>(
        state: &'a SharedState,
        identity: &'a AuthenticatedIdentity,
        peer_addr: &'p str,
    ) -> ClientRequestScope<'a, 'p> {
        ClientRequestScope::for_database(
            identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            peer_addr,
        )
        .expect("resolve client request scope")
    }

    fn rejection_reason(error: &crate::Error) -> String {
        match error {
            crate::Error::RejectedAuthz { resource, .. } => resource.clone(),
            other => panic!("expected an authz rejection, got {other:?}"),
        }
    }

    /// A scored, in-band request is admitted and its score is visible to RLS
    /// through `$auth.risk_score`.
    #[tokio::test]
    async fn scored_request_in_allow_band_is_admitted_and_exposes_its_score() {
        // Everything is allowed: the allow band covers the whole range.
        let (state, _dir) = test_state_with_risk(risk_config(true, 1.0, 2.0)).await;
        let identity = regular_identity(9201, AuthMethod::ScramSha256);
        let scope = scoped(&state, &identity, "10.0.0.1:5432");

        let result = check_request_admission(&state, &scope, "point_get")
            .expect("an in-band score must be admitted");
        assert!(result.is_some());

        let score = scope
            .scope()
            .auth()
            .risk_score
            .expect("an enabled scorer must stamp a score");
        let resolved =
            crate::control::security::predicate::PredicateValue::AuthRef("risk_score".to_string())
                .resolve(scope.scope().auth());
        assert_eq!(
            resolved,
            Some(serde_json::json!(score)),
            "$auth.risk_score must substitute into RLS predicates"
        );
    }

    #[tokio::test]
    async fn deny_band_refuses_the_request() {
        // Deny band starts at zero, so every score lands in it.
        let (state, _dir) = test_state_with_risk(risk_config(true, -1.0, 0.0)).await;
        let identity = regular_identity(9202, AuthMethod::ScramSha256);
        let scope = scoped(&state, &identity, "10.0.0.1:5432");

        let error = check_request_admission(&state, &scope, "point_get")
            .expect_err("a deny-band score must be refused");
        assert_eq!(rejection_reason(&error), "denied by risk policy");
    }

    /// The step-up band has no protocol behind it yet, so it fails closed —
    /// with its own reason, distinct from a plain deny.
    #[tokio::test]
    async fn step_up_band_refuses_with_a_distinct_reason() {
        // First request scores new_ip (0.15) + device_not_trusted (0.20) =
        // 0.35, which sits between these thresholds.
        let (state, _dir) = test_state_with_risk(risk_config(true, 0.3, 0.7)).await;
        let identity = regular_identity(9203, AuthMethod::ScramSha256);
        let scope = scoped(&state, &identity, "10.0.0.1:5432");

        let error = check_request_admission(&state, &scope, "point_get")
            .expect_err("the step-up band must not be admitted");
        assert_eq!(rejection_reason(&error), "step-up authentication required");
    }

    /// Server-owned work is exempt from the risk gate exactly as it is from
    /// the blacklist and rate-limit guards.
    #[tokio::test]
    async fn internal_service_identity_is_never_risk_refused() {
        let (state, _dir) = test_state_with_risk(risk_config(true, -1.0, 0.0)).await;
        let identity = internal_service_identity(9204);
        let scope = scoped(&state, &identity, "10.0.0.1:5432");

        assert_eq!(
            scope.scope().auth().risk_score,
            None,
            "exempt identities are unscored"
        );
        let result = check_request_admission(&state, &scope, "point_get")
            .expect("internal-service identities must never be risk-refused");
        assert!(result.is_none());
    }

    /// A scope built without a usable client address cannot be assessed, so
    /// the gate refuses rather than admitting an unscored request.
    #[tokio::test]
    async fn unassessed_request_fails_closed_when_scoring_is_enabled() {
        let (state, _dir) = test_state_with_risk(risk_config(true, 1.0, 2.0)).await;
        let identity = regular_identity(9205, AuthMethod::ScramSha256);
        // A transport label is not an address, so nothing can be scored
        // from it.
        let scope = scoped(&state, &identity, "http");

        let error = check_request_admission(&state, &scope, "point_get")
            .expect_err("an unassessed request must not be admitted");
        assert_eq!(
            rejection_reason(&error),
            "risk assessment unavailable for this request"
        );
    }

    /// The knob is not inert: the very same request that a deny-everything
    /// threshold refuses is admitted once the configuration says so, and
    /// nothing is scored at all while `enabled` is false.
    #[tokio::test]
    async fn configured_thresholds_change_the_outcome() {
        let identity = regular_identity(9206, AuthMethod::ScramSha256);

        let (denying, _dir_a) = test_state_with_risk(risk_config(true, -1.0, 0.0)).await;
        let scope = scoped(&denying, &identity, "10.0.0.1:5432");
        assert!(check_request_admission(&denying, &scope, "point_get").is_err());

        let (permitting, _dir_b) = test_state_with_risk(risk_config(true, 1.0, 2.0)).await;
        let scope = scoped(&permitting, &identity, "10.0.0.1:5432");
        assert!(check_request_admission(&permitting, &scope, "point_get").is_ok());

        let (disabled, _dir_c) = test_state_with_risk(risk_config(false, -1.0, 0.0)).await;
        let scope = scoped(&disabled, &identity, "10.0.0.1:5432");
        assert_eq!(scope.scope().auth().risk_score, None);
        assert!(check_request_admission(&disabled, &scope, "point_get").is_ok());
    }

    #[tokio::test]
    async fn blacklist_and_status_door_also_enforces_the_risk_gate() {
        let (state, _dir) = test_state_with_risk(risk_config(true, -1.0, 0.0)).await;
        let identity = regular_identity(9207, AuthMethod::ApiKey);
        let scope = scoped(&state, &identity, "10.0.0.1:5432");

        let error = check_blacklist_and_status(&state, &scope)
            .expect_err("the non-rate-limited door must refuse a deny-band request too");
        assert_eq!(rejection_reason(&error), "denied by risk policy");
    }

    // ── `check_blacklist_and_status` — the blacklist-only-plus-status door
    //    shared by ILP/OTLP ingest, CRDT delta sync, shape subscribe/resync,
    //    and pgwire COPY backup/restore. ──────────────────────────────────

    #[tokio::test]
    async fn blacklist_and_status_rejects_user_blacklisted_identity() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9101, AuthMethod::ApiKey);
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1:5432",
        )
        .expect("resolve client request scope");

        let result = check_blacklist_and_status(&state, &request);
        assert!(
            result.is_err(),
            "a user-blacklisted identity must be rejected"
        );
    }

    /// The IP half of the gate — this is what "peer address threading" is
    /// for: a client whose IP was never blacklisted by user id must still be
    /// rejected once its real peer address matches a `BLACKLIST IP` entry.
    #[tokio::test]
    async fn blacklist_and_status_rejects_blacklisted_peer_ip() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9102, AuthMethod::ApiKey);
        state
            .blacklist
            .blacklist_ip("10.0.0.0/8", "test ip ban", "admin", 0)
            .expect("blacklist CIDR range");

        let outside = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "203.0.113.5:5432",
        )
        .expect("resolve client request scope");
        let allowed = check_blacklist_and_status(&state, &outside);
        assert!(
            allowed.is_ok(),
            "an address outside the blacklisted range must be admitted"
        );

        let inside = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "10.1.2.3:5432",
        )
        .expect("resolve client request scope");
        let denied = check_blacklist_and_status(&state, &inside);
        assert!(
            denied.is_err(),
            "an address inside the blacklisted CIDR range must be rejected, proving the real \
             peer address (not an empty placeholder) reaches the IP-blacklist check"
        );
    }

    #[tokio::test]
    async fn blacklist_and_status_rejects_suspended_account() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9103, AuthMethod::ApiKey);
        let mut ctx = crate::control::security::auth_context::AuthContext::from_identity(
            &identity,
            "s_test_suspended_no_ratelimit".into(),
        );
        ctx.status = AuthStatus::Suspended;
        let request = RequestAuthScope::builder(&identity, state.auth_stores())
            .with_session_database(Some(DatabaseId::DEFAULT))
            .with_adopted_auth_context(ctx)
            .build_for_client("127.0.0.1:5432")
            .expect("resolve client request scope");

        let result = check_blacklist_and_status(&state, &request);
        assert!(
            result.is_err(),
            "a suspended account must be rejected even though no rate limit runs on this door"
        );
    }

    #[tokio::test]
    async fn blacklist_and_status_exempts_internal_service_identity() {
        let (state, _dir) = test_state().await;
        let identity = internal_service_identity(9104);
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");

        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1:5432",
        )
        .expect("resolve client request scope");

        let result = check_blacklist_and_status(&state, &request);
        assert!(
            result.is_ok(),
            "internal-service identities must never be blocked, even when blacklisted"
        );
    }

    #[tokio::test]
    async fn blacklist_and_status_allows_active_unblocked_identity() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9105, AuthMethod::ApiKey);
        let request = ClientRequestScope::for_database(
            &identity,
            state.auth_stores(),
            DatabaseId::DEFAULT,
            "127.0.0.1:5432",
        )
        .expect("resolve client request scope");

        let result = check_blacklist_and_status(&state, &request);
        assert!(
            result.is_ok(),
            "a non-blacklisted, active identity must be admitted with no rate limit involved"
        );
    }

    // ── Per-database request counting. ────────────────────────────────────

    fn qps(state: &SharedState) -> u64 {
        state.database_metrics.ensure_database(DatabaseId::DEFAULT);
        state.database_metrics.qps_total(DatabaseId::DEFAULT)
    }

    #[tokio::test]
    async fn admitted_request_counts_once() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9301, AuthMethod::ScramSha256);
        let request = scoped(&state, &identity, "127.0.0.1:5432");
        let before = qps(&state);

        check_request_admission(&state, &request, "point_get").expect("request is admitted");

        assert_eq!(qps(&state), before + 1);
    }

    #[tokio::test]
    async fn internal_service_request_is_not_counted() {
        let (state, _dir) = test_state().await;
        let identity = internal_service_identity(9302);
        let request = scoped(&state, &identity, "127.0.0.1:5432");
        let before = qps(&state);

        check_request_admission(&state, &request, "point_get").expect("exempt request passes");
        check_blacklist_and_status(&state, &request).expect("exempt request passes");

        assert_eq!(qps(&state), before);
    }

    #[tokio::test]
    async fn rate_limited_request_is_not_counted() {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new_with_rate_limit_config(
            dispatcher,
            wal,
            crate::control::security::ratelimit::config::RateLimitConfig {
                enabled: true,
                default_qps: 1,
                default_burst: 1,
                ..Default::default()
            },
        )
        .expect("construct shared state");
        let identity = regular_identity(9303, AuthMethod::ScramSha256);
        let request = scoped(&state, &identity, "127.0.0.1:5432");
        let before = qps(&state);

        check_request_admission(&state, &request, "point_get").expect("first request is admitted");
        let refused = check_request_admission(&state, &request, "point_get");

        assert!(refused.is_err(), "second request exceeds the burst of one");
        assert_eq!(qps(&state), before + 1, "only the admitted request counts");
    }

    #[tokio::test]
    async fn blacklist_and_status_door_counts_an_admitted_request_once() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9304, AuthMethod::ApiKey);
        let request = scoped(&state, &identity, "127.0.0.1:5432");
        let before = qps(&state);

        check_blacklist_and_status(&state, &request).expect("request is admitted");

        assert_eq!(qps(&state), before + 1);
    }

    #[tokio::test]
    async fn refused_request_is_not_counted_at_either_door() {
        let (state, _dir) = test_state().await;
        let identity = regular_identity(9305, AuthMethod::ApiKey);
        state
            .blacklist
            .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
            .expect("blacklist user");
        let request = scoped(&state, &identity, "127.0.0.1:5432");
        let before = qps(&state);

        assert!(check_request_admission(&state, &request, "point_get").is_err());
        assert!(check_blacklist_and_status(&state, &request).is_err());

        assert_eq!(qps(&state), before);
    }

    #[tokio::test]
    async fn read_only_and_restricted_statuses_enforced_at_admission() {
        use crate::control::security::jit::auth_user::{
            AuthUserRecord, LOCAL_PROVIDER, namespaced_auth_user_key,
        };
        use std::collections::HashMap;

        let (state, _dir) = test_state().await;
        let ro_id = regular_identity(9401, AuthMethod::ScramSha256);
        state
            .auth_users
            .upsert(AuthUserRecord {
                id: namespaced_auth_user_key(1, LOCAL_PROVIDER, "9401"),
                username: "ro-user".into(),
                email: String::new(),
                tenant_id: 1,
                provider: LOCAL_PROVIDER.into(),
                first_seen: 0,
                last_seen: 0,
                is_active: true,
                status: AuthStatus::ReadOnly,
                is_external: false,
                synced_claims: HashMap::new(),
                escalation_suspensions: 0,
            })
            .expect("seed read_only auth user");

        let req = scoped(&state, &ro_id, "127.0.0.1:5432");
        assert!(check_request_admission(&state, &req, "point_get").is_ok());
        assert!(check_blacklist_and_status(&state, &req).is_ok());
        assert!(check_request_admission(&state, &req, "point_put").is_err());
        assert!(check_request_admission(&state, &req, "kv_put").is_err());
        assert!(check_request_admission(&state, &req, "crdt_apply").is_err());
        assert!(check_write_admission(&state, &req).is_err());

        // Restricted user without scopes fails closed; with read scope admits reads and denies writes.
        let res_id = regular_identity(9402, AuthMethod::ScramSha256);
        let mut ctx_empty = crate::control::security::auth_context::AuthContext::from_identity(
            &res_id,
            "s_res_1".into(),
        );
        ctx_empty.status = AuthStatus::Restricted;
        let empty_req = RequestAuthScope::builder(&res_id, state.auth_stores())
            .with_session_database(Some(DatabaseId::DEFAULT))
            .with_adopted_auth_context(ctx_empty)
            .build_for_client("127.0.0.1:5432")
            .expect("build request scope");
        assert!(check_request_admission(&state, &empty_req, "point_get").is_err());
        assert!(check_write_admission(&state, &empty_req).is_err());

        let mut ctx_scoped = crate::control::security::auth_context::AuthContext::from_identity(
            &res_id,
            "s_res_2".into(),
        );
        ctx_scoped.status = AuthStatus::Restricted;
        ctx_scoped.permissions = vec!["read:orders".into()];
        let scoped_req = RequestAuthScope::builder(&res_id, state.auth_stores())
            .with_session_database(Some(DatabaseId::DEFAULT))
            .with_adopted_auth_context(ctx_scoped)
            .build_for_client("127.0.0.1:5432")
            .expect("build request scope");
        assert!(check_request_admission(&state, &scoped_req, "point_get").is_ok());
        assert!(check_request_admission(&state, &scoped_req, "point_put").is_err());
        assert!(check_write_admission(&state, &scoped_req).is_err());
    }

    #[tokio::test]
    async fn api_key_scopes_enforced_at_admission() {
        use crate::control::security::apikey::KeyScope;

        let (state, _dir) = test_state().await;
        let key_id =
            regular_identity(9403, AuthMethod::ApiKey).with_api_key_scopes(vec![KeyScope {
                permission: "read".into(),
                collection: "orders".into(),
            }]);
        let req = scoped(&state, &key_id, "127.0.0.1:5432");

        assert!(check_request_admission(&state, &req, "point_get").is_ok());
        assert!(check_request_admission(&state, &req, "kv_get").is_ok());
        assert!(check_request_admission(&state, &req, "point_put").is_err());
        assert!(check_request_admission(&state, &req, "kv_put").is_err());
        assert!(check_request_admission(&state, &req, "crdt_apply").is_err());
        assert!(check_write_admission(&state, &req).is_err());
    }

    #[tokio::test]
    async fn refused_request_never_records_known_ip_while_admitted_request_does() {
        // First request from unknown IP scores new_ip (0.15) + device_not_trusted (0.20) = 0.35,
        // landing in StepUp band [0.25, 0.70) and refusing.
        let (state, _dir) = test_state_with_risk(risk_config(true, 0.25, 0.70)).await;
        let blocked_user = regular_identity(9404, AuthMethod::ScramSha256);

        for _ in 0..3 {
            let scope = scoped(&state, &blocked_user, "198.51.100.77:5432");
            let err = check_request_admission(&state, &scope, "point_get")
                .expect_err("step-up must refuse retry too — refused IP must not become known");
            assert_eq!(rejection_reason(&err), "step-up authentication required");
        }

        // A user blocked by blacklist on a permissive risk config also must not record the IP.
        let (permissive, _dir2) = test_state_with_risk(risk_config(true, 1.0, 2.0)).await;
        let bl_user = regular_identity(9405, AuthMethod::ScramSha256);
        permissive
            .blacklist
            .blacklist_user("9405", "blocked", "admin", 0)
            .expect("blacklist user");
        let bl_scope = scoped(&permissive, &bl_user, "198.51.100.88:5432");
        assert!(check_request_admission(&permissive, &bl_scope, "point_get").is_err());
        let first_score = bl_scope.scope().auth().risk_score.expect("score");

        permissive
            .blacklist
            .unblacklist_user("9405")
            .expect("unblacklist");
        let after_unban = scoped(&permissive, &bl_user, "198.51.100.88:5433");
        // Score must remain high until admitted!
        assert!(
            (after_unban.scope().auth().risk_score.expect("score") - first_score).abs()
                < f64::EPSILON
        );

        // Once admitted, the IP is recorded so the next request sees lower score (no new_ip signal).
        check_request_admission(&permissive, &after_unban, "point_get").expect("admit after unban");
        let known_ip_scope = scoped(&permissive, &bl_user, "198.51.100.88:5434");
        assert!(known_ip_scope.scope().auth().risk_score.expect("score") < first_score);
    }
}
