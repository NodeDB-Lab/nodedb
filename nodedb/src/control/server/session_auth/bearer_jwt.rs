// SPDX-License-Identifier: BUSL-1.1

//! Bearer JWT authentication against the server-wide `[auth.jwt]` providers.

use tracing::{debug, warn};

use crate::control::security::bearer::{BearerAttempt, BearerMethod};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::state::SharedState;

/// Fail-closed per-request liveness check for retained [`VerifiedJwtClaims`].
///
/// Returns `Err(Error::SessionTokenRevoked)` when a provider revocation feed
/// covers the token or is fail-closed unavailable, and
/// `Err(Error::SessionTokenExpired)` when `jwks_registry` is absent or time
/// validation fails.
pub fn check_verified_jwt_active(
    state: &SharedState,
    verified: &VerifiedJwtClaims,
) -> crate::Result<()> {
    let Some(registry) = state.jwks_registry.as_ref() else {
        return Err(crate::Error::SessionTokenExpired);
    };
    registry
        .check_verified_jwt_active(verified)
        .map_err(|err| match err {
            crate::control::security::jwt::JwtError::Revoked
            | crate::control::security::jwt::JwtError::RevocationUnavailable => {
                crate::Error::SessionTokenRevoked
            }
            _ => crate::Error::SessionTokenExpired,
        })
}

/// Authenticate a bearer JWT across static `[auth.jwt]` and catalog OIDC
/// providers, returning the bound identity and verified claims.
///
/// `None` means "not authenticated", for every reason, including a deployment
/// with no `[auth.jwt]` registry at all. Every refusal records one
/// `AuthFailure` and every login records one `AuthSuccess` via [`BearerAttempt`].
pub async fn authenticate_bearer_jwt(
    state: &SharedState,
    token: &str,
    peer_addr: &str,
    session_id: &str,
) -> Option<(AuthenticatedIdentity, VerifiedJwtClaims)> {
    let mut attempt = BearerAttempt::new(BearerMethod::JwtBearer, peer_addr, session_id);
    if state.jwks_registry.is_none() {
        warn!("bearer token presented but no [auth.jwt] provider is configured; refusing");
        attempt.refuse(state, "no [auth.jwt] provider is configured");
        return None;
    }

    match crate::control::security::oidc::verify::verify_unified_bearer_token(
        state,
        token,
        &mut attempt,
    )
    .await
    {
        Ok((identity, verified)) => {
            attempt.accept(state, &identity, &verified.claims().sub);
            Some((identity, verified))
        }
        Err(refusal) => {
            debug!(reason = %refusal.reason, "bearer token rejected");
            attempt.refuse(state, &refusal.reason);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::config::auth::JwtAuthConfig;
    use crate::control::security::egress::EgressPolicy;
    use crate::control::security::jwks::registry::JwksRegistry;
    use crate::control::security::jwt::JwtClaims;
    use crate::wal::WalManager;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    fn now_secs() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
    }

    fn claims_with_exp(iat: u64, exp: u64) -> VerifiedJwtClaims {
        VerifiedJwtClaims::new_for_test(JwtClaims {
            sub: "alice".into(),
            tenant_id: 1,
            roles: Vec::new(),
            exp,
            nbf: 0,
            iat,
            iss: "https://idp.example".into(),
            aud: vec!["nodedb".into()],
            user_id: 1,
            jti: None,
            sid: None,
            token_use: None,
            is_superuser: false,
            extra: HashMap::new(),
        })
    }

    #[test]
    fn check_verified_jwt_active_fails_closed_without_registry() {
        let (state, _dir) = test_state();
        let now = now_secs();
        let valid = claims_with_exp(now - 10, now + 3_600);
        assert!(matches!(
            check_verified_jwt_active(&state, &valid),
            Err(crate::Error::SessionTokenExpired)
        ));
    }

    #[tokio::test]
    async fn check_verified_jwt_active_enforces_expiry() {
        let (mut state, _dir) = test_state();
        let registry =
            JwksRegistry::init(JwtAuthConfig::default(), Arc::new(EgressPolicy::strict()))
                .await
                .expect("init empty registry");
        Arc::get_mut(&mut state).expect("sole owner").jwks_registry = Some(Arc::new(registry));

        let now = now_secs();
        let active = claims_with_exp(now - 10, now + 3_600);
        assert!(check_verified_jwt_active(&state, &active).is_ok());

        let expired = claims_with_exp(now - 2_000, now - 1_000);
        assert!(matches!(
            check_verified_jwt_active(&state, &expired),
            Err(crate::Error::SessionTokenExpired)
        ));
    }

    #[tokio::test]
    async fn check_verified_jwt_active_enforces_revocation_feed() {
        let (mut state, _dir) = test_state();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        drop(listener);
        let policy = Arc::new(
            EgressPolicy::from_parts(
                true,
                &["localhost".into()],
                &["127.0.0.0/8".into(), "::1/128".into()],
            )
            .expect("loopback policy"),
        );
        let cfg = crate::config::auth::JwtAuthConfig {
            providers: vec![crate::config::auth::JwtProviderConfig {
                name: "idp".into(),
                jwks_url: format!("http://localhost:{port}/.well-known/jwks.json"),
                issuer: "https://auth.example.com".into(),
                audience: "nodedb".into(),
                tenant_id: 1,
                revocation_url: Some(format!("http://localhost:{port}/v1/revocations")),
                revocation_poll_secs: 30,
                revocation_fail_closed: true,
            }],
            ..crate::config::auth::JwtAuthConfig::default()
        };
        let registry = JwksRegistry::init(cfg, policy)
            .await
            .expect("init registry");
        let handle = registry
            .revocation_index("idp")
            .expect("revocation index present")
            .clone();
        Arc::get_mut(&mut state).expect("sole owner").jwks_registry = Some(Arc::new(registry));

        let now = now_secs();
        let claims = VerifiedJwtClaims::new_for_test_with_provider(
            JwtClaims {
                sub: "alice".into(),
                tenant_id: 1,
                roles: Vec::new(),
                exp: now + 3_600,
                nbf: 0,
                iat: now - 10,
                iss: "https://auth.example.com".into(),
                aud: vec!["nodedb".into()],
                user_id: 1,
                jti: Some("jti-rev".into()),
                sid: None,
                token_use: None,
                is_superuser: false,
                extra: HashMap::new(),
            },
            "idp",
        );

        // Unprimed + fail_closed => SessionTokenRevoked.
        assert!(matches!(
            check_verified_jwt_active(&state, &claims),
            Err(crate::Error::SessionTokenRevoked)
        ));

        // Prime empty => active.
        let now_dt = crate::control::security::revocation::utc_now();
        handle.apply_at(
            crate::control::security::revocation::Feed {
                as_of: now_dt,
                entries: Vec::new(),
                next_cursor: None,
                complete: true,
            },
            now_dt,
        );
        assert!(check_verified_jwt_active(&state, &claims).is_ok());

        // Revoke jti-rev => SessionTokenRevoked.
        handle.apply_at(
            crate::control::security::revocation::Feed {
                as_of: now_dt,
                entries: vec![crate::control::security::revocation::FeedEntry {
                    scope: crate::control::security::revocation::RevocationScope::Token {
                        jti: "jti-rev".into(),
                    },
                    reason: "compromised".into(),
                    revoked_at: now_dt,
                    expires_at: now_dt + chrono::Duration::minutes(15),
                }],
                next_cursor: None,
                complete: true,
            },
            now_dt,
        );
        assert!(matches!(
            check_verified_jwt_active(&state, &claims),
            Err(crate::Error::SessionTokenRevoked)
        ));
    }
}
