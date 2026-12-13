// SPDX-License-Identifier: BUSL-1.1

//! OIDC bearer-token verification entry point.
//!
//! Decodes the token header + payload (without verifying the signature) to
//! read the `iss` and `aud` claims, resolves the matching OIDC provider from
//! the catalog, delegates signature verification to `JwksRegistry`, applies claim mapping,
//! and constructs an ephemeral `AuthenticatedIdentity`.
//!
//! pgwire does NOT support OIDC bearer tokens (SCRAM-SHA-256 only).
//! Use the native protocol or HTTP for OIDC.

use nodedb_types::id::DatabaseId;
use tracing::debug;

use crate::control::security::bearer::{BearerAttempt, BearerMethod, BearerRefusal};
use crate::control::security::catalog::StoredOidcProvider;
use crate::control::security::identity::database_set::DatabaseSet;
use crate::control::security::identity::{
    AuthenticatedIdentity, ExternalClaims, ExternalProviderBinding, identity_from_external_claims,
};
use crate::control::security::jwks::registry::{
    UnifiedProvider, VerifiedJwtClaims, select_unified_provider,
};
use crate::control::security::jwt::JwtError;
use crate::control::security::util::base64_url_decode;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::claim_mapping::apply_claim_mapping;

/// Verify an OIDC bearer token and return an ephemeral `AuthenticatedIdentity`
/// alongside the opaque proof of claim verification.
///
/// Steps:
/// 1. Decode header + payload (no signature) to extract `iss` and `aud`.
/// 2. Route by `(iss, aud)` to one catalog provider, rejecting ambiguous routes.
/// 3. Verify signature, expiration, and not-before via `JwksRegistry`.
/// 4. Re-check the verified issuer and audience against the selected provider.
/// 5. Apply claim-mapping rules to derive `default_database`, `accessible_databases`, `roles`.
/// 6. Construct `AuthenticatedIdentity` with `auth_method = OidcBearer`.
/// 7. Apply the state-dependent `[auth.jwt]` policy: declared-scope
///    enforcement and JIT provisioning / account-status gating.
///
/// The returned [`VerifiedJwtClaims`] lets callers enrich a downstream
/// `AuthContext` (email, org, groups, permissions, metadata) via
/// `AuthContext::from_verified_jwt` / `RequestAuthScopeBuilder::with_verified_jwt`
/// — mirroring what the HTTP bearer-token path already does. Authority
/// (superuser, tenant, roles) always comes from the `AuthenticatedIdentity`
/// built here, never from the claims themselves.
///
/// Every refusal records one `AuthFailure` and every login records one
/// `AuthSuccess`, through [`BearerAttempt`]. `peer_addr` is the audit source.
/// `session_id` is the id the accepted session's `AuthContext` carries.
pub async fn verify_bearer_token(
    state: &SharedState,
    token: &str,
    peer_addr: &str,
    session_id: &str,
) -> crate::Result<(AuthenticatedIdentity, VerifiedJwtClaims)> {
    let mut attempt = BearerAttempt::new(BearerMethod::OidcBearer, peer_addr, session_id);
    match verify_unified_bearer_token(state, token, &mut attempt).await {
        Ok((identity, verified)) => {
            attempt.accept(state, &identity, &verified.claims().sub);
            Ok((identity, verified))
        }
        Err(refusal) => {
            attempt.refuse(state, &refusal.reason);
            Err(*refusal.error)
        }
    }
}

/// Unified bearer JWT/OIDC verification shared by HTTP/WS/OTLP/Sync and Native `OidcBearer`.
///
/// Routes across both static `[[auth.jwt.providers]]` and catalog `CREATE OIDC PROVIDER`
/// entries via [`select_unified_provider`], preserving static vs catalog JWKS cache
/// isolation and provider-specific identity binding.
pub(crate) async fn verify_unified_bearer_token(
    state: &SharedState,
    token: &str,
    attempt: &mut BearerAttempt<'_>,
) -> Result<(AuthenticatedIdentity, VerifiedJwtClaims), BearerRefusal> {
    // 1. Decode payload (no sig) to read `iss` and `aud`.
    let mut parts = token.split('.');
    let (Some(_header), Some(payload), Some(_signature), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(token_refusal(JwtError::MalformedToken));
    };
    let payload_bytes =
        base64_url_decode(payload).ok_or_else(|| token_refusal(JwtError::DecodingError))?;
    let unverified_claims: crate::control::security::jwt::JwtClaims =
        crate::util::bounded_json::from_slice(&payload_bytes)
            .map_err(|_| token_refusal(JwtError::InvalidClaims))?;
    attempt.set_claimed_sub(&unverified_claims.sub);

    // 2. Route across static + catalog providers by unverified `(iss, aud)`.
    let catalog = state.credentials.catalog();
    let catalog_providers = catalog.list_oidc_providers().map_err(|e| {
        BearerRefusal::new(
            format!("OIDC provider catalog read failed: {e}"),
            client_refusal_error(),
        )
    })?;
    let statics = state
        .jwks_registry
        .as_ref()
        .map_or(&[][..], |jwks| jwks.static_providers());
    let selected = select_unified_provider(
        statics,
        &catalog_providers,
        &unverified_claims.iss,
        &unverified_claims.aud,
    )
    .map_err(token_refusal)?;
    attempt.set_provider(selected.name(), Some(TenantId::new(selected.tenant_id())));

    // 3. Verify signature, time, and config-level claim policy via JwksRegistry.
    let jwks = state.jwks_registry.as_ref().ok_or_else(|| {
        BearerRefusal::new(
            "no JWKS registry is configured to verify the token",
            client_refusal_error(),
        )
    })?;

    match selected {
        UnifiedProvider::Static(provider) => {
            let (identity, verified) = jwks
                .validate_static_provider(provider, token)
                .await
                .map_err(token_refusal)?;
            crate::control::security::jwt_policy::enforce_stateful_jwt_policy(
                state,
                verified.claims(),
                &identity,
            )
            .map_err(BearerRefusal::from_error)?;
            Ok((identity, verified))
        }
        UnifiedProvider::Catalog(provider) => {
            let verified = jwks
                .validate_with_catalog_provider(&provider.provider_name, &provider.jwks_uri, token)
                .await
                .map_err(token_refusal)?;
            let verified_claims = verified.claims();

            validate_selected_provider_claims(provider, verified_claims).map_err(token_refusal)?;

            let tenant_id = provider.tenant_id;
            let tenant_exists = catalog
                .load_all_tenants()
                .map_err(|e| {
                    BearerRefusal::new(
                        format!("tenant catalog read failed: {e}"),
                        crate::Error::OidcProviderTenantUnavailable { tenant_id },
                    )
                })?
                .into_iter()
                .any(|tenant| tenant.tenant_id == tenant_id);
            if !tenant_exists {
                return Err(BearerRefusal::from_error(
                    crate::Error::OidcProviderTenantUnavailable { tenant_id },
                ));
            }

            let mapping = apply_claim_mapping(verified_claims, &provider.claim_mapping);
            let default_db = mapping
                .default_database
                .map(DatabaseId::new)
                .ok_or_else(|| {
                    BearerRefusal::from_error(crate::Error::OidcNoDefaultDatabase {
                        sub: verified_claims.sub.clone(),
                    })
                })?;

            let mut accessible: smallvec::SmallVec<[DatabaseId; 4]> =
                smallvec::smallvec![default_db];
            for &db_raw in &mapping.accessible_databases {
                let db = DatabaseId::new(db_raw);
                if !accessible.contains(&db) {
                    accessible.push(db);
                }
            }

            debug!(
                provider = %provider.provider_name,
                sub = %verified_claims.sub,
                iss = %verified_claims.iss,
                default_db = %default_db.as_u64(),
                "OIDC token verified"
            );

            let identity = identity_from_external_claims(
                ExternalClaims {
                    user_id: verified_claims.user_id,
                    subject: &verified_claims.sub,
                    provider: &verified_claims.iss,
                    role_names: &mapping.roles,
                    asserted_superuser: false,
                },
                ExternalProviderBinding::mapped_databases(
                    TenantId::new(tenant_id),
                    default_db,
                    DatabaseSet::Some(accessible),
                ),
            )
            .with_token_expiry_ms(jwks.session_expiry_ms(&verified));

            crate::control::security::jwt_policy::enforce_stateful_jwt_policy(
                state,
                verified_claims,
                &identity,
            )
            .map_err(BearerRefusal::from_error)?;

            Ok((identity, verified))
        }
    }
}

/// Re-check selected provider constraints after signature and time validation.
fn validate_selected_provider_claims(
    provider: &StoredOidcProvider,
    claims: &crate::control::security::jwt::JwtClaims,
) -> Result<(), JwtError> {
    if claims.iss != provider.issuer {
        return Err(JwtError::InvalidIssuer);
    }
    // Exact equality against one element of the token's audience list — never
    // a substring or prefix test: a token whose audience list carries an
    // unrelated value must not pass this provider's audience constraint.
    if provider.audience.as_deref().is_some_and(|expected| {
        !expected.is_empty() && !claims.aud.iter().any(|value| value == expected)
    }) {
        return Err(JwtError::InvalidAudience);
    }
    Ok(())
}

/// A token-stage refusal: the audit log records `error`, and the client sees one generic error.
fn token_refusal(error: JwtError) -> BearerRefusal {
    BearerRefusal::new(error.to_string(), client_refusal_error())
}

/// The one client-visible error of every token-stage refusal.
/// Route, signature, algorithm, and token-state details remain non-observable.
fn client_refusal_error() -> crate::Error {
    crate::Error::BadRequest {
        detail: "OIDC authentication failed".into(),
    }
}
