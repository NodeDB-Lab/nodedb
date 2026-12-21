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
    crate::control::security::jwks::check_verified_jwt_active(
        state.jwks_registry.as_deref(),
        verified,
    )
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
#[path = "bearer_jwt_tests.rs"]
mod tests;
