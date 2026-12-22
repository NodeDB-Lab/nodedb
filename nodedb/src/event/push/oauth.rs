// SPDX-License-Identifier: BUSL-1.1

//! Google OAuth2 RS256 JWT assertion builder and single-flight access token cache.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use nodedb_types::DatabaseId;
use parking_lot::RwLock;
use rsa::PrivateKey;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{SignatureEncoding, Signer};
use serde::Deserialize;
use sha2_011::Sha256;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;
use zeroize::Zeroizing;

use super::error::PushError;
use super::fcm::{FCM_CLIENT_OPTIONS, FcmClient};
use super::secret::GOOGLE_OAUTH_TOKEN_URI;
use crate::control::security::egress::{
    EgressFault, EgressPolicy, SystemLookup, classify as egress_classify, egress_client,
};

const FCM_SCOPE: &str = "https://www.googleapis.com/auth/firebase.messaging";
const JWT_LIFETIME_SECS: i64 = 3600;
const REFRESH_SKEW: Duration = Duration::from_secs(300);

type ScopeKey = (DatabaseId, u64);

struct CachedToken {
    access_token: Zeroizing<String>,
    refresh_at: Instant,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: u64,
}

/// Build and RS256-sign a Google OAuth2 JWT assertion for FCM.
pub fn build_rs256_jwt(
    private_key_pem: &str,
    private_key_id: &str,
    client_email: &str,
    audience: &str,
    now_unix_secs: i64,
) -> Result<String, PushError> {
    let private_key =
        PrivateKey::from_pkcs8_pem(private_key_pem).map_err(|e| PushError::InvalidPrivateKey {
            detail: e.to_string(),
        })?;
    let header_json = sonic_rs::to_vec(&sonic_rs::json!({
        "alg": "RS256",
        "typ": "JWT",
        "kid": private_key_id,
    }))
    .map_err(|e| PushError::JwtSign {
        detail: e.to_string(),
    })?;
    let claims_json = sonic_rs::to_vec(&sonic_rs::json!({
        "iss": client_email,
        "scope": FCM_SCOPE,
        "aud": audience,
        "iat": now_unix_secs,
        "exp": now_unix_secs + JWT_LIFETIME_SECS,
    }))
    .map_err(|e| PushError::JwtSign {
        detail: e.to_string(),
    })?;

    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header_json),
        URL_SAFE_NO_PAD.encode(claims_json)
    );
    let signing_key = SigningKey::<Sha256>::new(private_key);
    let signature = signing_key.sign(signing_input.as_bytes());
    Ok(format!(
        "{}.{}",
        signing_input,
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    ))
}

#[derive(Default)]
struct CacheState {
    tokens: HashMap<ScopeKey, CachedToken>,
    scope_epochs: HashMap<ScopeKey, u64>,
    global_epoch: u64,
    refresh_locks: HashMap<ScopeKey, Arc<AsyncMutex<()>>>,
}

/// Per-`(DatabaseId, tenant_id)` OAuth2 token cache with single-flight refresh
/// and a lazily initialized shared [`FcmClient`] pool.
pub struct FcmOAuthCache {
    state: RwLock<CacheState>,
    #[cfg(test)]
    token_endpoint: String,
    http: reqwest::Client,
    egress_policy: Option<Arc<EgressPolicy>>,
    fcm_client: OnceLock<Arc<FcmClient>>,
}

impl FcmOAuthCache {
    /// Production cache targeting the hardcoded [`GOOGLE_OAUTH_TOKEN_URI`] with
    /// egress policy enforcement, zero redirects, and bounded timeouts.
    pub fn new(egress_policy: Arc<EgressPolicy>) -> Result<Self, PushError> {
        let http = egress_client(
            Arc::clone(&egress_policy),
            Arc::new(SystemLookup),
            FCM_CLIENT_OPTIONS,
        )
        .map_err(|e| PushError::ClientInit {
            detail: format!("oauth2 http client init failed: {e}"),
        })?;
        Ok(Self {
            state: RwLock::new(CacheState::default()),
            #[cfg(test)]
            token_endpoint: GOOGLE_OAUTH_TOKEN_URI.to_string(),
            http,
            egress_policy: Some(egress_policy),
            fcm_client: OnceLock::new(),
        })
    }

    /// Construct with an explicit token endpoint (for unit tests).
    #[cfg(test)]
    pub(crate) fn with_token_endpoint(token_endpoint: String, http: reqwest::Client) -> Self {
        Self {
            state: RwLock::new(CacheState::default()),
            token_endpoint,
            http,
            egress_policy: None,
            fcm_client: OnceLock::new(),
        }
    }

    /// Return the shared pooled [`FcmClient`] bound to this cache's egress policy.
    pub fn fcm_client(&self) -> Result<Arc<FcmClient>, PushError> {
        if let Some(client) = self.fcm_client.get() {
            return Ok(Arc::clone(client));
        }
        let policy = self
            .egress_policy
            .as_ref()
            .ok_or_else(|| PushError::ClientInit {
                detail: "egress policy is not configured for FcmOAuthCache".to_string(),
            })?;
        let client = Arc::new(FcmClient::new(Arc::clone(policy))?);
        let _ = self.fcm_client.set(Arc::clone(&client));
        Ok(self.fcm_client.get().map(Arc::clone).unwrap_or(client))
    }

    /// Invalidate the cached token for `(database_id, tenant_id)` and bump its
    /// epoch so any in-flight refresh for the prior key cannot repopulate the cache.
    pub fn invalidate(&self, database_id: DatabaseId, tenant_id: u64) {
        let key = (database_id, tenant_id);
        let mut state = self.state.write();
        state.tokens.remove(&key);
        let epoch = state.scope_epochs.entry(key).or_insert(0);
        *epoch = epoch.wrapping_add(1);
        if state
            .refresh_locks
            .get(&key)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            state.refresh_locks.remove(&key);
        }
    }

    /// Drop every cached token and bump the global epoch (e.g. snapshot reload).
    pub fn clear_all(&self) {
        let mut state = self.state.write();
        state.tokens.clear();
        state.global_epoch = state.global_epoch.wrapping_add(1);
        state
            .refresh_locks
            .retain(|_, lock| Arc::strong_count(lock) > 1);
    }

    /// Return a valid bearer access token, refreshing once per scope under concurrency.
    pub async fn get_token(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        private_key_pem: &str,
        private_key_id: &str,
        client_email: &str,
    ) -> Result<Zeroizing<String>, PushError> {
        let key = (database_id, tenant_id);
        if let Some(tok) = self.cached_if_fresh(&key) {
            return Ok(tok);
        }

        let lock = {
            let mut state = self.state.write();
            Arc::clone(
                state
                    .refresh_locks
                    .entry(key)
                    .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
            )
        };
        let _guard = lock.lock().await;

        let result = self
            .refresh_locked(&key, private_key_pem, private_key_id, client_email)
            .await;
        drop(_guard);
        drop(lock);
        self.prune_refresh_lock(&key);
        result
    }

    /// Perform a live OAuth2 token exchange without mutating the cache.
    pub async fn verify_credentials(
        &self,
        private_key_pem: &str,
        private_key_id: &str,
        client_email: &str,
    ) -> Result<(), PushError> {
        let _ = self
            .exchange_jwt_for_token(private_key_pem, private_key_id, client_email)
            .await?;
        Ok(())
    }

    async fn exchange_jwt_for_token(
        &self,
        private_key_pem: &str,
        private_key_id: &str,
        client_email: &str,
    ) -> Result<(Zeroizing<String>, u64), PushError> {
        #[cfg(test)]
        let token_endpoint = self.token_endpoint.as_str();
        #[cfg(not(test))]
        let token_endpoint = GOOGLE_OAUTH_TOKEN_URI;

        if let Some(policy) = &self.egress_policy {
            policy.check_url(token_endpoint)?;
        }

        let now = chrono::Utc::now().timestamp();
        let pem_owned = Zeroizing::new(private_key_pem.to_owned());
        let kid_owned = private_key_id.to_owned();
        let email_owned = client_email.to_owned();
        let aud_owned = token_endpoint.to_owned();
        let jwt = tokio::task::spawn_blocking(move || {
            build_rs256_jwt(&pem_owned, &kid_owned, &email_owned, &aud_owned, now)
        })
        .await
        .map_err(|e| PushError::JwtSign {
            detail: format!("jwt signing task failed: {e}"),
        })??;
        let jwt = Zeroizing::new(jwt);

        let form_body = Zeroizing::new(format!(
            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={}",
            jwt.as_str()
        ));
        let resp = match self
            .http
            .post(token_endpoint)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form_body.as_str().to_owned())
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                return Err(match egress_classify(&err) {
                    EgressFault::Refused(egress_err) => PushError::Egress(egress_err),
                    _ => PushError::TokenExchange {
                        detail: err.to_string(),
                    },
                });
            }
        };
        let status = resp.status();
        let raw_bytes = Zeroizing::new(
            resp.bytes()
                .await
                .map_err(|e| PushError::TokenExchange {
                    detail: e.to_string(),
                })?
                .to_vec(),
        );
        if !status.is_success() {
            return Err(PushError::TokenExchange {
                detail: format!("HTTP {status}"),
            });
        }
        let parsed: TokenResponse =
            sonic_rs::from_slice(&raw_bytes).map_err(|_| PushError::InvalidTokenResponse {
                detail: "invalid OAuth2 token response JSON".to_string(),
            })?;
        if parsed.access_token.is_empty() {
            return Err(PushError::InvalidTokenResponse {
                detail: "empty access_token".to_string(),
            });
        }
        Ok((Zeroizing::new(parsed.access_token), parsed.expires_in))
    }

    async fn refresh_locked(
        &self,
        key: &ScopeKey,
        private_key_pem: &str,
        private_key_id: &str,
        client_email: &str,
    ) -> Result<Zeroizing<String>, PushError> {
        let (global_epoch, scope_epoch) = {
            let state = self.state.read();
            if let Some(tok) = Self::fresh_from_state(&state, key) {
                return Ok(tok);
            }
            (
                state.global_epoch,
                state.scope_epochs.get(key).copied().unwrap_or(0),
            )
        };

        let (token, expires_in) = self
            .exchange_jwt_for_token(private_key_pem, private_key_id, client_email)
            .await?;

        let ttl = Duration::from_secs(expires_in);
        let skew = if ttl <= Duration::from_secs(600) {
            ttl / 2
        } else {
            REFRESH_SKEW
        };
        let refresh_after = ttl.saturating_sub(skew);

        let mut state = self.state.write();
        let cur_scope_epoch = state.scope_epochs.get(key).copied().unwrap_or(0);
        if state.global_epoch == global_epoch && cur_scope_epoch == scope_epoch {
            state.tokens.insert(
                *key,
                CachedToken {
                    access_token: token.clone(),
                    refresh_at: Instant::now() + refresh_after,
                },
            );
        }
        Ok(token)
    }

    fn prune_refresh_lock(&self, key: &ScopeKey) {
        let mut state = self.state.write();
        if state
            .refresh_locks
            .get(key)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            state.refresh_locks.remove(key);
        }
    }

    fn cached_if_fresh(&self, key: &ScopeKey) -> Option<Zeroizing<String>> {
        Self::fresh_from_state(&self.state.read(), key)
    }

    fn fresh_from_state(state: &CacheState, key: &ScopeKey) -> Option<Zeroizing<String>> {
        let entry = state.tokens.get(key)?;
        if Instant::now() < entry.refresh_at {
            Some(entry.access_token.clone())
        } else {
            None
        }
    }
}

#[cfg(test)]
#[path = "oauth_tests.rs"]
mod tests;
