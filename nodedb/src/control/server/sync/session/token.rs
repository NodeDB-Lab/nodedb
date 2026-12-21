// SPDX-License-Identifier: BUSL-1.1

//! Token refresh: rotate JWT without reconnecting.

use std::sync::Arc;
use std::time::Instant;

use tracing::{info, warn};

use crate::control::security::identity::AuthMethod;
use crate::control::security::sessions::{KillReason, SessionTokenClaims};
use crate::control::server::session_auth::check_verified_jwt_active;
use crate::control::state::SharedState;

use super::super::security::{
    UpgradeAuthResult, check_token_refresh_needed, validate_upgrade_token,
};
use super::super::wire::*;
use super::state::SyncSession;

/// Build a failed `TokenRefreshAckMsg` carrying `message` in `error`, so every
/// refusal branch below produces the same envelope shape.
pub(super) fn refusal_ack(message: &str) -> Option<SyncFrame> {
    let ack = TokenRefreshAckMsg {
        success: false,
        error: Some(message.into()),
        expires_in_secs: 0,
    };
    SyncFrame::try_encode(SyncMessageType::TokenRefreshAck, &ack)
}

impl SyncSession {
    /// Handle a token refresh request. Validate the new JWT, and if
    /// it belongs to the same tenant, upgrade the session with the
    /// new credentials. Invalid tokens keep the existing session
    /// credentials and respond with an error.
    ///
    /// The replacement token is authenticated through the same gate as the
    /// handshake, so a session cannot rotate onto a credential the server
    /// would have refused at connect time.
    pub async fn handle_token_refresh(
        &mut self,
        msg: &TokenRefreshMsg,
        shared: Option<&Arc<SharedState>>,
    ) -> Option<SyncFrame> {
        self.last_activity = Instant::now();

        if !self.authenticated
            || self
                .identity
                .as_ref()
                .is_none_or(|identity| !matches!(identity.auth_method, AuthMethod::OidcBearer))
        {
            return refusal_ack("token refresh requires an authenticated OIDC session");
        }

        if msg.new_token.is_empty() {
            return refusal_ack("empty token");
        }

        // No verifier (no `SharedState`, or no `[auth.jwt]` provider) means the
        // replacement credential cannot be checked, so the rotation is refused
        // and the session keeps the identity it already proved.
        let validated = validate_upgrade_token(
            shared.map(Arc::as_ref),
            &msg.new_token,
            &self.device_metadata.remote_addr,
            &self.session_id,
        )
        .await;

        match validated {
            UpgradeAuthResult::Authenticated {
                identity: new_identity,
                verified_jwt: new_verified_jwt,
                expires_in_secs,
            } => {
                if let Some(current_tenant) = self.tenant_id
                    && new_identity.tenant_id != current_tenant
                {
                    warn!(
                        session = %self.session_id,
                        current_tenant = current_tenant.as_u64(),
                        new_tenant = new_identity.tenant_id.as_u64(),
                        "token refresh rejected: tenant mismatch"
                    );
                    return refusal_ack("tenant mismatch");
                }
                if let Some(current) = self.identity.as_ref() {
                    if new_identity.user_id != current.user_id {
                        warn!(
                            session = %self.session_id,
                            current_user_id = current.user_id,
                            new_user_id = new_identity.user_id,
                            "token refresh rejected: user mismatch"
                        );
                        return refusal_ack("user mismatch");
                    }

                    let current_database = current
                        .default_database
                        .unwrap_or(nodedb_types::DatabaseId::DEFAULT);
                    let new_database = new_identity
                        .default_database
                        .unwrap_or(nodedb_types::DatabaseId::DEFAULT);
                    if new_database != current_database {
                        warn!(
                            session = %self.session_id,
                            current_database = current_database.as_u64(),
                            new_database = new_database.as_u64(),
                            "token refresh rejected: database mismatch"
                        );
                        return refusal_ack("database mismatch");
                    }
                }
                if let Some(binding) = self.binding.as_ref() {
                    let prev_claims = self
                        .verified_jwt
                        .as_ref()
                        .map(SessionTokenClaims::from_verified);
                    binding.set_token_claims(SessionTokenClaims::from_verified(&new_verified_jwt));
                    if let Some(state) = shared.map(Arc::as_ref)
                        && let Err(err) = check_verified_jwt_active(state, &new_verified_jwt)
                    {
                        if let Some(prev) = prev_claims {
                            binding.set_token_claims(prev);
                        }
                        if matches!(err, crate::Error::SessionTokenRevoked) {
                            state
                                .session_registry
                                .kill_session_by_id(binding.session_id(), KillReason::TokenRevoked);
                        }
                        warn!(
                            session = %self.session_id,
                            error = %err,
                            "token refresh rejected after claim binding: new token is no longer active"
                        );
                        return refusal_ack("invalid bearer token");
                    }
                    if let Some(expiry_ms) = new_identity.token_expiry_ms {
                        binding.set_token_expiry_ms(expiry_ms);
                    }
                }
                self.username = Some(new_identity.username.clone());
                self.verified_jwt = Some(*new_verified_jwt);
                self.identity = Some(*new_identity);
                self.refresh_hinted_expiry_ms = None;
                info!(
                    session = %self.session_id,
                    "JWT token refreshed successfully"
                );
                let ack = TokenRefreshAckMsg {
                    success: true,
                    error: None,
                    expires_in_secs,
                };
                SyncFrame::try_encode(SyncMessageType::TokenRefreshAck, &ack)
            }
            UpgradeAuthResult::Rejected { reason } => {
                warn!(
                    session = %self.session_id,
                    "token refresh FAILED — keeping existing credentials"
                );
                refusal_ack(reason)
            }
        }
    }

    /// The `TokenRefreshRequired` hint for a token inside the refresh window.
    /// One hint goes out per token: a rotation brings a new expiry, and a new
    /// hint when that expiry nears.
    pub fn token_refresh_hint(
        &mut self,
        refresh_window_secs: u64,
        now_ms: u64,
    ) -> Option<SyncFrame> {
        let expiry_ms = self.identity.as_ref()?.token_expiry_ms;
        let expires_in_secs = check_token_refresh_needed(expiry_ms, refresh_window_secs, now_ms)?;
        if self.refresh_hinted_expiry_ms == expiry_ms {
            return None;
        }
        self.refresh_hinted_expiry_ms = expiry_ms;
        SyncFrame::try_encode(
            SyncMessageType::TokenRefreshRequired,
            &TokenRefreshRequiredMsg { expires_in_secs },
        )
    }
}

#[cfg(test)]
#[path = "token_tests.rs"]
mod tests;
