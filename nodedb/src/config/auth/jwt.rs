// SPDX-License-Identifier: BUSL-1.1

//! JWT authentication configuration (`[auth.jwt]` and `[[auth.jwt.providers]]`).

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

/// JWT authentication configuration.
///
/// Supports multiple identity providers (Auth0, Clerk, Keycloak, etc.),
/// each with its own JWKS endpoint and claim mapping.
///
/// ```toml
/// [auth.jwt]
/// allowed_algorithms = ["RS256", "ES256"]
///
/// [[auth.jwt.providers]]
/// name = "nodedb-auth"
/// jwks_url = "https://auth.example.com/.well-known/jwks.json"
/// issuer = "https://auth.example.com"
/// audience = "nodedb"
/// tenant_id = 42
/// ```
///
/// JWKS fetches go through the `[egress]` policy. A provider on a private
/// network needs its host on that allow-list.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JwtAuthConfig {
    /// JWKS refresh interval in seconds (default: 3600 = 1 hour).
    #[serde(default = "default_jwks_refresh")]
    pub jwks_refresh_secs: u64,

    /// Minimum interval between on-demand JWKS re-fetches for unknown `kid`
    /// (default: 60 seconds). Prevents abuse of unknown-kid triggering floods.
    #[serde(default = "default_jwks_min_refetch")]
    pub jwks_min_refetch_secs: u64,

    /// Allowed JWT algorithms. Tokens using other algorithms are rejected.
    /// Empty = allow RS256 + ES256 (safe defaults). `"none"` is always rejected.
    #[serde(default = "default_allowed_algorithms")]
    pub allowed_algorithms: Vec<String>,

    /// Clock skew tolerance in seconds for `exp`/`nbf`/`iat` validation.
    #[serde(default = "default_clock_skew")]
    pub clock_skew_secs: u64,

    /// Maximum accepted JWT lifetime (`exp - iat`) in seconds.
    #[serde(default = "default_max_token_lifetime")]
    pub max_token_lifetime_secs: u64,

    /// Path to cache JWKS on disk for offline fallback.
    /// If set, JWKS responses are persisted and used when providers are unreachable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jwks_cache_path: Option<String>,

    /// Identity providers. Each has its own JWKS endpoint, issuer, and audience.
    #[serde(default)]
    pub providers: Vec<JwtProviderConfig>,

    /// Enable JIT (Just-In-Time) user provisioning from JWT claims.
    /// When true, `_system.auth_users` records are auto-created on first JWT auth.
    #[serde(default)]
    pub jit_provisioning: bool,

    /// Sync claims from JWT to `_system.auth_users` on each request.
    /// Updates email, status, roles, groups, etc. when they change in the JWT.
    /// Only has an effect while `jit_provisioning` is on — it is the sync half
    /// of the same feature. Read by
    /// `control::security::jwt_policy::provision_and_check_status`.
    #[serde(default = "default_true")]
    pub jit_sync_claims: bool,

    /// Claim mapping: renames provider-specific claim names onto the fields
    /// NodeDB reads (`email`, `groups`, `metadata`, `org_id`, `org_ids`,
    /// `permissions`, `roles`, `scope_expires`, `status`). Applied after
    /// signature, route, and time validation by
    /// `control::security::jwt_policy::remap_claims`, on both bearer routes.
    ///
    /// Entries are `"<provider claim>" = "<NodeDB field>"`. The source claim is
    /// kept alongside the copy. A source name resolves as an exact claim key
    /// first, then as a dotted path through nested claims
    /// (`"realm_access.roles"`), so a claim name containing a dot needs no
    /// escaping. A target outside the field list above, or two claims competing
    /// for one target, fails startup.
    #[serde(default)]
    pub claims: std::collections::HashMap<String, String>,

    /// Claim name for account status (e.g., "account_status", "status").
    /// If present in the JWT, its value is checked against `blocked_statuses`
    /// and a match rejects the token before any identity is issued.
    /// A token that does not carry the claim is not blocked.
    /// Resolved as an exact claim key first, then as a dotted path through
    /// nested claims.
    #[serde(default)]
    pub status_claim: Option<String>,

    /// Status values that block access (e.g., ["suspended", "banned", "deactivated"]).
    /// If the JWT status claim matches any of these — case-insensitively — the
    /// token is rejected. Enforced by
    /// `control::security::jwt_policy::check_blocked_status`.
    #[serde(default)]
    pub blocked_statuses: Vec<String>,

    /// Enforce scope declaration: reject a token whose `permissions` claim
    /// names a scope this server has never defined. Effective scope *grants*
    /// always come from the scope-grant store; this closes the gap where an
    /// undefined name still reaches `$auth.permissions` RLS predicates.
    /// Enforced by `control::security::jwt_policy::enforce_declared_scopes`.
    #[serde(default)]
    pub enforce_scopes: bool,

    /// Maximum age in seconds of a cached revocation feed before a
    /// fail-closed provider rejects tokens as unavailable (default: 60).
    /// Decoupled from `revocation_poll_secs` so brief network blips at fast
    /// poll cadences do not trip fail-closed outages.
    #[serde(default = "default_revocation_stale_threshold_secs")]
    pub revocation_stale_threshold_secs: u64,
}

/// Configuration for a single JWT identity provider.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtProviderConfig {
    /// Provider name (for logging and diagnostics).
    pub name: String,

    /// JWKS endpoint URL. It must pass the `[egress]` policy: `https://`,
    /// or `http://` for a host on its allow-list.
    pub jwks_url: String,

    /// Expected `iss` claim. Empty = don't validate issuer for this provider.
    #[serde(default)]
    pub issuer: String,

    /// Expected `aud` claim. Empty = don't validate audience for this provider.
    #[serde(default)]
    pub audience: String,

    /// Tenant assigned to identities authenticated through this provider.
    ///
    /// This is deliberately required: it is a server-side binding, never a
    /// tenant selection supplied by untrusted JWT claims.
    pub tenant_id: u64,

    /// Optional URL of the provider's revocation feed (`GET /v1/revocations`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revocation_url: Option<String>,

    /// Polling interval in seconds for the revocation feed (default: 30).
    #[serde(default = "default_revocation_poll_secs")]
    pub revocation_poll_secs: u64,

    /// Reject tokens when the revocation feed is unprimed or stale.
    #[serde(default)]
    pub revocation_fail_closed: bool,
}

impl JwtProviderConfig {
    /// Validate provider config against the `[egress]` policy. Fail-closed:
    /// empty `issuer` is rejected; `jwks_url` must pass the policy.
    pub fn validate(
        &self,
        policy: &crate::control::security::egress::EgressPolicy,
    ) -> crate::Result<()> {
        if self.name.trim().is_empty() {
            return Err(crate::Error::Config {
                detail: "auth.jwt provider must have a non-empty name".into(),
            });
        }
        if self.issuer.trim().is_empty() {
            return Err(crate::Error::Config {
                detail: format!(
                    "auth.jwt provider '{}' must set a non-empty `issuer`; \
                     empty issuer would disable issuer validation and allow \
                     cross-tenant token acceptance",
                    self.name
                ),
            });
        }
        policy
            .check_url(&self.jwks_url)
            .map_err(|e| crate::Error::Config {
                detail: format!("auth.jwt provider '{}' has unsafe jwks_url: {e}", self.name),
            })?;
        if let Some(revocation_url) = &self.revocation_url {
            policy
                .check_url(revocation_url)
                .map_err(|e| crate::Error::Config {
                    detail: format!(
                        "auth.jwt provider '{}' has unsafe revocation_url: {e}",
                        self.name
                    ),
                })?;
            if self.revocation_poll_secs == 0 {
                return Err(crate::Error::Config {
                    detail: format!(
                        "auth.jwt provider '{}' revocation_poll_secs must be greater than zero",
                        self.name
                    ),
                });
            }
        }
        Ok(())
    }
}

impl JwtAuthConfig {
    /// Validate all providers against the `[egress]` policy. Called by the
    /// server-config loader and JWKS registry construction so
    /// misconfiguration fails before authentication.
    pub fn validate(
        &self,
        policy: &crate::control::security::egress::EgressPolicy,
    ) -> crate::Result<()> {
        if self.jwks_refresh_secs == 0 {
            return Err(crate::Error::Config {
                detail: "auth.jwt jwks_refresh_secs must be greater than zero".into(),
            });
        }
        if self.max_token_lifetime_secs == 0 {
            return Err(crate::Error::Config {
                detail: "auth.jwt max_token_lifetime_secs must be greater than zero".into(),
            });
        }
        if self.revocation_stale_threshold_secs == 0 {
            return Err(crate::Error::Config {
                detail: "auth.jwt revocation_stale_threshold_secs must be greater than zero".into(),
            });
        }
        crate::control::security::jwt_policy::validate_claim_remap(&self.claims)?;
        let mut provider_names = HashSet::with_capacity(self.providers.len());
        for provider in &self.providers {
            provider.validate(policy)?;
            if provider.revocation_url.is_some()
                && provider.revocation_fail_closed
                && self.revocation_stale_threshold_secs <= provider.revocation_poll_secs
            {
                return Err(crate::Error::Config {
                    detail: format!(
                        "auth.jwt revocation_stale_threshold_secs ({}) must exceed \
                         provider '{}' revocation_poll_secs ({}) when revocation_fail_closed is enabled",
                        self.revocation_stale_threshold_secs,
                        provider.name,
                        provider.revocation_poll_secs
                    ),
                });
            }
            if !provider_names.insert(provider.name.as_str()) {
                return Err(crate::Error::Config {
                    detail: format!(
                        "auth.jwt providers contain duplicate static provider name {:?}",
                        provider.name
                    ),
                });
            }
        }

        for (index, provider) in self.providers.iter().enumerate() {
            for other in self.providers.iter().skip(index + 1) {
                if provider.issuer != other.issuer {
                    continue;
                }

                if provider.audience.is_empty() || other.audience.is_empty() {
                    return Err(crate::Error::Config {
                        detail: format!(
                            "auth.jwt providers '{}' and '{}' share issuer '{}' but \
                             every shared-issuer route must use a distinct non-empty audience",
                            provider.name, other.name, provider.issuer
                        ),
                    });
                }
                if provider.audience == other.audience {
                    return Err(crate::Error::Config {
                        detail: format!(
                            "auth.jwt providers '{}' and '{}' duplicate the issuer/audience \
                             route ({:?}, {:?})",
                            provider.name, other.name, provider.issuer, provider.audience
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

fn default_jwks_refresh() -> u64 {
    3600
}
fn default_jwks_min_refetch() -> u64 {
    60
}
fn default_clock_skew() -> u64 {
    60
}
fn default_max_token_lifetime() -> u64 {
    86_400
}
fn default_allowed_algorithms() -> Vec<String> {
    vec!["RS256".into(), "ES256".into()]
}
fn default_revocation_poll_secs() -> u64 {
    30
}
fn default_revocation_stale_threshold_secs() -> u64 {
    60
}
fn default_true() -> bool {
    true
}

impl Default for JwtAuthConfig {
    fn default() -> Self {
        Self {
            jwks_refresh_secs: default_jwks_refresh(),
            jwks_min_refetch_secs: default_jwks_min_refetch(),
            allowed_algorithms: default_allowed_algorithms(),
            clock_skew_secs: default_clock_skew(),
            max_token_lifetime_secs: default_max_token_lifetime(),
            jwks_cache_path: None,
            providers: Vec::new(),
            jit_provisioning: false,
            jit_sync_claims: true,
            claims: std::collections::HashMap::new(),
            status_claim: None,
            blocked_statuses: Vec::new(),
            enforce_scopes: false,
            revocation_stale_threshold_secs: default_revocation_stale_threshold_secs(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jwt_section(body: &str) -> JwtAuthConfig {
        toml::from_str(body).expect("the [auth.jwt] section must deserialize")
    }

    /// The enforcement knobs must survive the config file → struct hop that
    /// the server-config loader performs; a knob that never arrives cannot be
    /// enforced no matter what the enforcement site does.
    #[test]
    fn jwt_policy_knobs_load_from_a_config_section() {
        let config = jwt_section(
            r#"
            jit_provisioning = true
            jit_sync_claims = false
            enforce_scopes = true
            status_claim = "account_status"
            blocked_statuses = ["suspended"]

            [claims]
            upn = "email"
            "#,
        );
        config
            .validate(&crate::control::security::egress::EgressPolicy::strict())
            .expect("section must be valid");

        assert!(config.jit_provisioning);
        assert!(!config.jit_sync_claims);
        assert!(config.enforce_scopes);
        assert_eq!(config.status_claim.as_deref(), Some("account_status"));
        assert_eq!(config.blocked_statuses, vec!["suspended".to_owned()]);
        assert_eq!(config.claims.get("upn").map(String::as_str), Some("email"));
    }

    #[test]
    fn claim_remap_onto_an_unread_field_fails_validation() {
        let config = jwt_section(
            r#"
            [claims]
            upn = "e_mail"
            "#,
        );
        let err = config
            .validate(&crate::control::security::egress::EgressPolicy::strict())
            .expect_err("a mapping no reader consults must fail startup");
        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn provider_revocation_defaults_and_validation() {
        let strict = crate::control::security::egress::EgressPolicy::strict();
        let cfg = jwt_section(
            r#"
            [[providers]]
            name = "idp"
            jwks_url = "https://auth.example.com/.well-known/jwks.json"
            issuer = "https://auth.example.com"
            audience = "nodedb"
            tenant_id = 1
            revocation_url = "https://auth.example.com/v1/revocations"
            "#,
        );
        cfg.validate(&strict).expect("valid https revocation_url");
        assert_eq!(cfg.providers[0].revocation_poll_secs, 30);
        assert!(!cfg.providers[0].revocation_fail_closed);

        let unsafe_url = jwt_section(
            r#"
            [[providers]]
            name = "idp"
            jwks_url = "https://auth.example.com/.well-known/jwks.json"
            issuer = "https://auth.example.com"
            tenant_id = 1
            revocation_url = "http://auth.example.com/v1/revocations"
            "#,
        );
        assert!(unsafe_url.validate(&strict).is_err());

        let zero_poll = jwt_section(
            r#"
            [[providers]]
            name = "idp"
            jwks_url = "https://auth.example.com/.well-known/jwks.json"
            issuer = "https://auth.example.com"
            tenant_id = 1
            revocation_url = "https://auth.example.com/v1/revocations"
            revocation_poll_secs = 0
            "#,
        );
        assert!(zero_poll.validate(&strict).is_err());
    }

    #[test]
    fn revocation_stale_threshold_defaults_to_60_and_validates_against_poll() {
        let strict = crate::control::security::egress::EgressPolicy::strict();
        let default_cfg = JwtAuthConfig::default();
        assert_eq!(default_cfg.revocation_stale_threshold_secs, 60);
        default_cfg.validate(&strict).expect("default config valid");

        let parsed = jwt_section(
            r#"
            revocation_stale_threshold_secs = 15
            max_token_lifetime_secs = 60
            [[providers]]
            name = "fast-poll"
            jwks_url = "https://idp.example.com/jwks.json"
            issuer = "https://idp.example.com"
            tenant_id = 1
            revocation_url = "https://idp.example.com/revocations"
            revocation_poll_secs = 2
            revocation_fail_closed = true
            "#,
        );
        let allow_idp = crate::control::security::egress::EgressPolicy::from_parts(
            true,
            &["idp.example.com".into()],
            &[],
        )
        .expect("policy");
        parsed
            .validate(&allow_idp)
            .expect("decoupled threshold > poll_secs valid");
        assert_eq!(parsed.revocation_stale_threshold_secs, 15);
        assert_eq!(parsed.max_token_lifetime_secs, 60);

        let zero = jwt_section("revocation_stale_threshold_secs = 0");
        assert!(zero.validate(&strict).is_err());

        let self_dos = jwt_section(
            r#"
            revocation_stale_threshold_secs = 15
            [[providers]]
            name = "slow-poll"
            jwks_url = "https://idp.example.com/jwks.json"
            issuer = "https://idp.example.com"
            tenant_id = 1
            revocation_url = "https://idp.example.com/revocations"
            revocation_poll_secs = 30
            revocation_fail_closed = true
            "#,
        );
        assert!(
            self_dos.validate(&allow_idp).is_err(),
            "fail_closed with stale_threshold <= poll_secs must be rejected"
        );
    }
}
