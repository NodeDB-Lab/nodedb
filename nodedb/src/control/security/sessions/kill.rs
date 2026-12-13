// SPDX-License-Identifier: BUSL-1.1

//! Kill signals of [`SessionRegistry`], by target.
//!
//! Every function here sends on a watch under a read lock, so it does no I/O
//! and it is safe on the metadata apply path. A session row stays until the
//! session's own drop path removes it.

use std::net::SocketAddr;

use chrono::{DateTime, Utc};

use super::registry::{AUTH_METHOD_OIDC, KillReason, RegisteredSession, SessionRegistry};
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::revocation::RevocationIndex;

impl SessionRegistry {
    /// Signal every session `selects` accepts. Returns the number signalled.
    fn kill_where(
        &self,
        reason: KillReason,
        selects: impl Fn(&RegisteredSession) -> bool,
    ) -> usize {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        let mut killed = 0;
        for session in sessions.values().filter(|session| selects(session)) {
            let _ = session.kill_tx.send(reason);
            killed += 1;
        }
        killed
    }

    /// Kill all sessions of the credential-store user `user_id`.
    ///
    /// An OIDC session carries the `user_id` of its token claims. That number
    /// shares no id space with the credential store, so a session with an equal
    /// number belongs to a different principal and stays open.
    pub fn kill_sessions_for_stored_user(&self, user_id: u64, reason: KillReason) -> usize {
        self.kill_where(reason, |s| {
            s.user_id == user_id && s.auth_method != AUTH_METHOD_OIDC
        })
    }

    /// Kill all OIDC sessions whose token claims carry `user_id`. A
    /// credential-store user with an equal number stays connected.
    pub fn kill_sessions_for_oidc_user(&self, user_id: u64, reason: KillReason) -> usize {
        self.kill_where(reason, |s| {
            s.user_id == user_id && s.auth_method == AUTH_METHOD_OIDC
        })
    }

    /// Kill all sessions of a tenant.
    pub fn kill_sessions_for_tenant(&self, tenant_id: u64, reason: KillReason) -> usize {
        self.kill_where(reason, |s| s.tenant_id == tenant_id)
    }

    /// Kill the sessions of a tenant that run in `database`.
    pub fn kill_sessions_for_tenant_in_database(
        &self,
        tenant_id: u64,
        database: nodedb_types::DatabaseId,
        reason: KillReason,
    ) -> usize {
        self.kill_where(reason, |s| {
            s.tenant_id == tenant_id && s.current_database() == database
        })
    }

    /// Kill all sessions authenticated by the API key `key_id`.
    pub fn kill_sessions_for_api_key(&self, key_id: &str, reason: KillReason) -> usize {
        self.kill_where(reason, |s| s.api_key_id.as_deref() == Some(key_id))
    }

    /// Kill the sessions a blacklist entry for `blacklisted_id` refuses.
    ///
    /// `check_blacklist` compares the entry with [`user_entry_id`], which reads
    /// no auth method. So a number covers stored and OIDC principals alike, and
    /// this kills exactly that set.
    pub fn kill_sessions_for_blacklisted_user(
        &self,
        blacklisted_id: &str,
        reason: KillReason,
    ) -> usize {
        self.kill_where(reason, |s| {
            user_entry_id(s.user_id, &s.db_user) == blacklisted_id
        })
    }

    /// Kill all sessions whose peer IP `matches` accepts.
    ///
    /// A peer address that names no IP never matches. `matches` receives the
    /// bare IP text, with the port removed.
    pub fn kill_sessions_for_ip(
        &self,
        reason: KillReason,
        matches: impl Fn(&str) -> bool,
    ) -> usize {
        self.kill_where(reason, |s| {
            s.peer_addr
                .parse::<SocketAddr>()
                .is_ok_and(|peer| matches(&peer.ip().to_string()))
        })
    }

    /// Kill one session by id. Returns its bound database, or `None` when the
    /// session does not exist.
    pub fn kill_session_by_id(
        &self,
        session_id: &str,
        reason: KillReason,
    ) -> Option<nodedb_types::DatabaseId> {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        let session = sessions.get(session_id)?;
        let database = session.current_database();
        let _ = session.kill_tx.send(reason);
        Some(database)
    }

    /// Kill all live OIDC sessions for `provider_name` whose retained token
    /// claims are covered by `index` as of `now`. Returns the number signalled.
    pub fn kill_revoked_oidc_sessions(
        &self,
        provider_name: &str,
        index: &RevocationIndex,
        now: DateTime<Utc>,
    ) -> usize {
        if index.is_empty() {
            return 0;
        }
        self.kill_where(KillReason::TokenRevoked, |s| {
            if s.auth_method != AUTH_METHOD_OIDC {
                return false;
            }
            let guard = s.token_claims.read();
            let Some(claims) = guard.as_ref() else {
                return false;
            };
            claims.token_provider.as_deref() == Some(provider_name)
                && index.covers(
                    claims.token_jti.as_deref(),
                    claims.token_sid.as_deref(),
                    &claims.token_sub,
                    claims.token_iat,
                    now,
                )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::security::revocation::{Feed, FeedEntry, RevocationScope};
    use crate::control::security::sessions::{SessionParams, SessionTokenClaims};

    fn ts(secs: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(secs, 0).expect("valid timestamp")
    }

    fn oidc_params(
        provider: &str,
        sub: &str,
        jti: Option<&str>,
        sid: Option<&str>,
        iat: u64,
    ) -> SessionParams {
        SessionParams {
            user_id: 1,
            username: sub.into(),
            db_user: sub.into(),
            peer_addr: "127.0.0.1:1".into(),
            protocol: "native".into(),
            auth_method: AUTH_METHOD_OIDC.into(),
            tenant_id: 1,
            credential_version: 0,
            current_database: None,
            token_expiry_ms: None,
            api_key_id: None,
            token_claims: Some(SessionTokenClaims {
                token_jti: jti.map(str::to_owned),
                token_sid: sid.map(str::to_owned),
                token_sub: sub.into(),
                token_iat: iat,
                token_provider: Some(provider.into()),
            }),
        }
    }

    #[test]
    fn kill_revoked_oidc_sessions_isolates_provider_and_scopes() {
        let reg = SessionRegistry::new();
        let target_user = reg
            .register(
                "s-user",
                &oidc_params("idp-a", "alice", Some("j1"), None, 500),
            )
            .unwrap();
        let newer_user = reg
            .register(
                "s-new",
                &oidc_params("idp-a", "alice", Some("j2"), None, 1_000),
            )
            .unwrap();
        let other_provider = reg
            .register(
                "s-other",
                &oidc_params("idp-b", "alice", Some("j1"), None, 500),
            )
            .unwrap();
        let target_api_key = reg
            .register(
                "s-key",
                &oidc_params("idp-a", "api_key:k1", None, None, 500),
            )
            .unwrap();
        let mut stored_params = oidc_params("idp-a", "alice", Some("j1"), None, 500);
        stored_params.auth_method = "password".into();
        let stored_session = reg.register("s-stored", &stored_params).unwrap();

        let mut index = RevocationIndex::default();
        index.apply(Feed {
            as_of: ts(1_000),
            entries: vec![
                FeedEntry {
                    scope: RevocationScope::User {
                        user_id: "alice".into(),
                        issued_before: ts(1_000),
                    },
                    reason: "password_reset".into(),
                    revoked_at: ts(1_000),
                    expires_at: ts(2_000),
                },
                FeedEntry {
                    scope: RevocationScope::ApiKey {
                        api_key_id: "k1".into(),
                        issued_before: ts(1_000),
                    },
                    reason: "key_rotated".into(),
                    revoked_at: ts(1_000),
                    expires_at: ts(2_000),
                },
            ],
            next_cursor: None,
            complete: true,
        });

        let killed = reg.kill_revoked_oidc_sessions("idp-a", &index, ts(1_100));
        assert_eq!(killed, 2);
        assert_eq!(*target_user.borrow(), KillReason::TokenRevoked);
        assert_eq!(*target_api_key.borrow(), KillReason::TokenRevoked);
        assert_eq!(*newer_user.borrow(), KillReason::Alive);
        assert_eq!(*other_provider.borrow(), KillReason::Alive);
        assert_eq!(*stored_session.borrow(), KillReason::Alive);
    }

    #[tokio::test]
    async fn bind_session_rechecks_revocation_and_tracks_claims_for_live_kill() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use crate::bridge::dispatch::Dispatcher;
        use crate::config::auth::{JwtAuthConfig, JwtProviderConfig};
        use crate::control::security::egress::EgressPolicy;
        use crate::control::security::identity::{
            AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
        };
        use crate::control::security::jwks::registry::{JwksRegistry, VerifiedJwtClaims};
        use crate::control::security::jwt::JwtClaims;
        use crate::control::security::sessions::{SessionBindRequest, bind_session};
        use crate::control::state::SharedState;
        use crate::types::{DatabaseId, TenantId};
        use crate::wal::WalManager;

        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("t.wal")).expect("wal"));
        let (dispatcher, _) = Dispatcher::new(1, 64);
        let mut state = SharedState::new(dispatcher, wal).expect("state");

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
        let cfg = JwtAuthConfig {
            providers: vec![JwtProviderConfig {
                name: "idp".into(),
                jwks_url: format!("http://localhost:{port}/.well-known/jwks.json"),
                issuer: "https://auth.example.com".into(),
                audience: "nodedb".into(),
                tenant_id: 1,
                revocation_url: Some(format!("http://localhost:{port}/v1/revocations")),
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            }],
            ..JwtAuthConfig::default()
        };
        let registry = JwksRegistry::init(cfg, policy)
            .await
            .expect("init registry");
        let handle = registry.revocation_index("idp").expect("handle").clone();
        Arc::get_mut(&mut state).expect("sole owner").jwks_registry = Some(Arc::new(registry));

        let now = crate::control::security::revocation::utc_now();
        let now_u64 = u64::try_from(now.timestamp()).unwrap_or(0);
        let verified = VerifiedJwtClaims::new_for_test_with_provider(
            JwtClaims {
                sub: "alice".into(),
                tenant_id: 1,
                roles: Vec::new(),
                exp: now_u64 + 3_600,
                nbf: 0,
                iat: now_u64 - 10,
                iss: "https://auth.example.com".into(),
                aud: vec!["nodedb".into()],
                user_id: 7,
                jti: Some("jti-live".into()),
                sid: Some("sid-live".into()),
                token_use: Some("access".into()),
                is_superuser: false,
                extra: HashMap::new(),
            },
            "idp",
        );
        let identity = AuthenticatedIdentity::new_regular(
            7,
            "alice",
            TenantId::new(1),
            AuthMethod::OidcBearer,
            vec![Role::ReadOnly],
            Some(DatabaseId::DEFAULT),
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );

        let mut req = SessionBindRequest::new(&identity, "native", "127.0.0.1:1");
        req.verified_jwt = Some(&verified);
        let binding = bind_session(&state, req).expect("bind succeeds before revocation");
        let kill_rx = binding.kill_signal();

        // Publish revocation -> live session is signalled with TokenRevoked.
        handle.apply_at(
            Feed {
                as_of: now,
                entries: vec![FeedEntry {
                    scope: RevocationScope::Token {
                        jti: "jti-live".into(),
                    },
                    reason: "compromised".into(),
                    revoked_at: now,
                    expires_at: now + chrono::Duration::minutes(15),
                }],
                next_cursor: None,
                complete: true,
            },
            now,
        );
        let killed = handle.with_index(|idx| {
            state
                .session_registry
                .kill_revoked_oidc_sessions("idp", idx, now)
        });
        assert_eq!(killed, 1);
        assert_eq!(*kill_rx.borrow(), KillReason::TokenRevoked);

        // New bind with the revoked token must fail and leave no row.
        drop(binding);
        let mut req2 = SessionBindRequest::new(&identity, "native", "127.0.0.1:2");
        req2.verified_jwt = Some(&verified);
        assert!(matches!(
            bind_session(&state, req2),
            Err(crate::Error::SessionTokenRevoked)
        ));
        assert_eq!(state.session_registry.count(None), 0);
    }
}
