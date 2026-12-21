// SPDX-License-Identifier: BUSL-1.1

//! The three public entry points — `validate`, `validate_with_claims`,
//! `validate_with_catalog_provider` — plus the claim-policy gate both bearer
//! routes converge on.

use tracing::debug;

use crate::config::auth::{JwtAuthConfig, JwtProviderConfig};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwt::{JwtClaims, JwtError, validate_time_claims};

use super::cache_identity::catalog_cache_identity;
use super::claims::{build_identity, validate_provider_claims};
use super::state::{DecodedToken, JwksRegistry};
use super::verified::VerifiedJwtClaims;

impl JwksRegistry {
    /// Validate a JWT token using JWKS, routing by the `iss` and `aud` claims.
    ///
    /// Flow:
    /// 1. Decode header + payload (no signature) via [`Self::decode_unverified`].
    /// 2. Match `iss` and `aud` to a configured provider via [`Self::find_provider`].
    /// 3. Resolve the verification key (cache lookup + on-demand re-fetch).
    /// 4. Verify signature, `exp`, `nbf` via [`Self::verify_signature_and_time`].
    /// 5. Validate `iss`, `aud` against the matched provider.
    /// 6. Build and return an `AuthenticatedIdentity` bound to that provider's tenant.
    pub async fn validate(&self, token: &str) -> Result<AuthenticatedIdentity, JwtError> {
        self.validate_with_claims(token)
            .await
            .map(|(identity, _)| identity)
    }

    /// Validate a JWT and retain an opaque proof for rich session claims.
    pub(crate) async fn validate_with_claims(
        &self,
        token: &str,
    ) -> Result<(AuthenticatedIdentity, VerifiedJwtClaims), JwtError> {
        let decoded = self.decode_unverified(token)?;
        let provider = self.find_provider(&decoded.claims.iss, &decoded.claims.aud)?;
        self.validate_decoded_static_provider(provider, decoded)
            .await
    }

    /// Validate a JWT against a pre-selected static provider, preserving static
    /// cache isolation and static-provider identity binding.
    pub(crate) async fn validate_static_provider(
        &self,
        provider: &JwtProviderConfig,
        token: &str,
    ) -> Result<(AuthenticatedIdentity, VerifiedJwtClaims), JwtError> {
        let decoded = self.decode_unverified(token)?;
        self.validate_decoded_static_provider(provider, decoded)
            .await
    }

    async fn validate_decoded_static_provider(
        &self,
        provider: &JwtProviderConfig,
        decoded: DecodedToken<'_>,
    ) -> Result<(AuthenticatedIdentity, VerifiedJwtClaims), JwtError> {
        let key = self.resolve_key(provider, &decoded).await?;
        self.verify_signature_and_time(&decoded, &key, &provider.name)?;
        validate_provider_claims(provider, &decoded.claims)?;
        self.check_provider_not_revoked(&provider.name, &decoded.claims)?;

        let mut claims = decoded.claims;
        self.apply_claim_policy(&mut claims)?;
        let kid = decoded.header.kid.as_deref().unwrap_or("");
        let identity = build_identity(&claims, provider.tenant_id)
            .with_token_expiry_ms(self.expiry_ms_of(&claims));

        debug!(
            username = %identity.username,
            tenant_id = provider.tenant_id,
            provider = %provider.name,
            kid = %kid,
            "JWKS JWT validated"
        );

        Ok((
            identity,
            VerifiedJwtClaims::for_static_provider(claims, provider.name.clone()),
        ))
    }

    /// Validate a JWT using a named catalog provider whose JWKS endpoint is
    /// provided dynamically (catalog OIDC providers not in the static config).
    ///
    /// Catalog keysets use a separate cache identity bound to their endpoint,
    /// so they cannot reuse a static provider's keys or a prior endpoint's
    /// keys after a catalog provider is recreated.
    pub async fn validate_with_catalog_provider(
        &self,
        provider_name: &str,
        jwks_uri: &str,
        token: &str,
    ) -> Result<VerifiedJwtClaims, JwtError> {
        let decoded = self.decode_unverified(token)?;
        let kid = decoded.header.kid.as_deref().unwrap_or("");
        let cache_identity = catalog_cache_identity(provider_name, jwks_uri);
        let key = match self.cache.get(&cache_identity, kid) {
            Some(k) => k,
            None => {
                self.refetch_catalog_key(provider_name, jwks_uri, &cache_identity, kid)
                    .await?
            }
        };
        self.verify_signature_and_time(&decoded, &key, provider_name)?;

        let mut claims = decoded.claims;
        self.apply_claim_policy(&mut claims)?;

        debug!(
            provider = %provider_name,
            kid = %kid,
            sub = %claims.sub,
            "JWKS JWT validated via catalog provider"
        );
        self.check_key_not_revoked(
            &super::verified::ProviderKey::Catalog(provider_name.to_owned()),
            &claims,
        )?;
        Ok(VerifiedJwtClaims::for_catalog_provider(
            claims,
            provider_name.to_owned(),
        ))
    }

    /// Check if any providers are configured.
    pub fn is_configured(&self) -> bool {
        !self.providers.is_empty()
    }

    /// The `[auth.jwt]` section this registry was built from.
    ///
    /// Exposed so the post-verification gate that needs server state
    /// (`jwt_policy::enforce_stateful_jwt_policy`) reads the same config the
    /// verification pipeline does, instead of a second copy that could drift.
    pub(crate) fn jwt_config(&self) -> &JwtAuthConfig {
        &self.config
    }

    /// Apply the config-only claim policy to a token that has passed
    /// signature, route, and time validation: remap the provider's claim names
    /// onto the fields NodeDB reads, then refuse a token whose status claim
    /// carries a blocked value.
    ///
    /// Both bearer routes converge here — the HTTP static-provider path via
    /// [`Self::validate_with_claims`] and the native/OIDC catalog path via
    /// [`Self::validate_with_catalog_provider`] — so neither can skip it.
    fn apply_claim_policy(&self, claims: &mut JwtClaims) -> Result<(), JwtError> {
        crate::control::security::jwt_policy::remap_claims(&self.config.claims, claims);
        crate::control::security::jwt_policy::check_blocked_status(
            self.config.status_claim.as_deref(),
            &self.config.blocked_statuses,
            claims,
        )
    }

    /// Re-check the `exp` (and the rest of the time-claim envelope) of
    /// previously verified claims against the current clock.
    ///
    /// `exp` is validated once, inside [`Self::verify_signature_and_time`],
    /// at the moment a token is authenticated. A caller that retains a
    /// [`VerifiedJwtClaims`] beyond that single check — e.g. a native
    /// session, which keeps it for the connection's lifetime to re-derive
    /// `$auth.*` enrichment on every request — must call this once per use
    /// so a token that expires mid-connection is caught instead of being
    /// re-applied indefinitely. Reuses [`validate_time_claims`] with this
    /// registry's configured clock-skew tolerance — the exact comparison and
    /// skew allowance the original authentication used.
    pub(crate) fn session_expiry_ms(&self, verified: &VerifiedJwtClaims) -> u64 {
        self.expiry_ms_of(verified.claims())
    }

    /// The first millisecond [`validate_time_claims`] refuses these claims as
    /// expired. That is one second past `exp` plus the clock skew, because the
    /// check compares whole seconds with `>`.
    fn expiry_ms_of(&self, claims: &JwtClaims) -> u64 {
        claims
            .exp
            .saturating_add(self.config.clock_skew_secs)
            .saturating_add(1)
            .saturating_mul(1_000)
    }

    pub(crate) fn check_not_expired(&self, verified: &VerifiedJwtClaims) -> Result<(), JwtError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        validate_time_claims(
            verified.claims(),
            now,
            self.config.clock_skew_secs,
            self.config.max_token_lifetime_secs,
        )
    }

    pub(crate) fn check_key_not_revoked(
        &self,
        provider_key: &super::verified::ProviderKey,
        claims: &JwtClaims,
    ) -> Result<(), JwtError> {
        let handle = self.revocations.read().get(provider_key).cloned();
        let Some(handle) = handle else {
            return Ok(());
        };
        handle.check_active(
            claims.jti.as_deref(),
            claims.sid.as_deref(),
            &claims.sub,
            claims.iat,
            crate::control::security::revocation::utc_now(),
        )
    }

    pub(crate) fn check_provider_not_revoked(
        &self,
        provider_name: &str,
        claims: &JwtClaims,
    ) -> Result<(), JwtError> {
        self.check_key_not_revoked(
            &super::verified::ProviderKey::Static(provider_name.to_owned()),
            claims,
        )
    }

    pub(crate) fn check_verified_jwt_active(
        &self,
        verified: &VerifiedJwtClaims,
    ) -> Result<(), JwtError> {
        self.check_not_expired(verified)?;
        if let Some(provider_key) = verified.provider_key() {
            self.check_key_not_revoked(provider_key, verified.claims())?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn revocation_index(
        &self,
        provider_name: &str,
    ) -> Option<crate::control::security::revocation::RevocationIndexHandle> {
        self.revocations
            .read()
            .get(&super::verified::ProviderKey::Static(
                provider_name.to_owned(),
            ))
            .cloned()
    }
}

/// Fail-closed per-request liveness check for retained [`VerifiedJwtClaims`].
///
/// Returns `Err(Error::SessionTokenRevoked)` when a provider revocation feed
/// covers the token or is fail-closed unavailable, and
/// `Err(Error::SessionTokenExpired)` when `registry` is absent or time
/// validation fails.
pub(crate) fn check_verified_jwt_active(
    registry: Option<&JwksRegistry>,
    verified: &VerifiedJwtClaims,
) -> crate::Result<()> {
    let Some(registry) = registry else {
        return Err(crate::Error::SessionTokenExpired);
    };
    registry
        .check_verified_jwt_active(verified)
        .map_err(|err| match err {
            JwtError::Revoked | JwtError::RevocationUnavailable => {
                crate::Error::SessionTokenRevoked
            }
            _ => crate::Error::SessionTokenExpired,
        })
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
