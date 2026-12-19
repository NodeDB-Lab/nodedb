// SPDX-License-Identifier: BUSL-1.1

//! Google OAuth2 RS256 JWT assertion builder and single-flight access token cache.

use std::collections::HashMap;
use std::sync::Arc;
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
use super::secret::GOOGLE_OAUTH_TOKEN_URI;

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

/// Per-`(DatabaseId, tenant_id)` OAuth2 token cache with single-flight refresh.
pub struct FcmOAuthCache {
    state: RwLock<CacheState>,
    token_endpoint: String,
    http: reqwest::Client,
}

impl Default for FcmOAuthCache {
    fn default() -> Self {
        Self::new()
    }
}

impl FcmOAuthCache {
    /// Production cache targeting the hardcoded [`GOOGLE_OAUTH_TOKEN_URI`].
    pub fn new() -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self::with_token_endpoint(GOOGLE_OAUTH_TOKEN_URI.to_string(), http)
    }

    /// Construct with an explicit token endpoint (for unit tests).
    pub fn with_token_endpoint(token_endpoint: String, http: reqwest::Client) -> Self {
        Self {
            state: RwLock::new(CacheState::default()),
            token_endpoint,
            http,
        }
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

        // Re-check and snapshot epochs after acquiring the single-flight lock.
        let (global_epoch, scope_epoch) = {
            let state = self.state.read();
            if let Some(tok) = Self::fresh_from_state(&state, &key) {
                return Ok(tok);
            }
            (
                state.global_epoch,
                state.scope_epochs.get(&key).copied().unwrap_or(0),
            )
        };

        let now = chrono::Utc::now().timestamp();
        let jwt = Zeroizing::new(build_rs256_jwt(
            private_key_pem,
            private_key_id,
            client_email,
            &self.token_endpoint,
            now,
        )?);
        let form_body = Zeroizing::new(format!(
            "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion={}",
            jwt.as_str()
        ));
        let resp = self
            .http
            .post(&self.token_endpoint)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form_body.as_str().to_owned())
            .send()
            .await
            .map_err(|e| PushError::TokenExchange {
                detail: e.to_string(),
            })?;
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

        let ttl = Duration::from_secs(parsed.expires_in);
        let refresh_after = ttl.saturating_sub(REFRESH_SKEW);
        let token = Zeroizing::new(parsed.access_token);
        let mut state = self.state.write();
        let cur_scope_epoch = state.scope_epochs.get(&key).copied().unwrap_or(0);
        if state.global_epoch == global_epoch && cur_scope_epoch == scope_epoch {
            state.tokens.insert(
                key,
                CachedToken {
                    access_token: token.clone(),
                    refresh_at: Instant::now() + refresh_after,
                },
            );
        }
        Ok(token)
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
mod tests {
    use super::*;
    use rsa::PublicKey;
    use rsa::pkcs1v15::{Signature, VerifyingKey};
    use rsa::pkcs8::{EncodePrivateKey, LineEnding};
    use rsa::signature::Verifier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn test_keypair() -> (String, PublicKey) {
        let mut rng = getrandom::SysRng;
        let priv_key = PrivateKey::new(&mut rng, 1024).expect("keygen");
        let pub_key = PublicKey::from(&priv_key);
        let pem = priv_key
            .to_pkcs8_pem(LineEnding::LF)
            .expect("encode")
            .to_string();
        (pem, pub_key)
    }

    #[test]
    fn rs256_jwt_verifies_with_public_key() {
        let (pem, pub_key) = test_keypair();
        let jwt = build_rs256_jwt(
            &pem,
            "kid-1",
            "fcm@demo.iam.gserviceaccount.com",
            GOOGLE_OAUTH_TOKEN_URI,
            1_700_000_000,
        )
        .expect("jwt");
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3);
        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let sig_bytes = URL_SAFE_NO_PAD.decode(parts[2]).expect("sig b64");
        let sig = Signature::try_from(sig_bytes.as_slice()).expect("sig parse");
        let verifying_key = VerifyingKey::<Sha256>::new(pub_key);
        verifying_key
            .verify(signing_input.as_bytes(), &sig)
            .expect("signature verifies");
    }

    async fn spawn_mock_oauth_server(
        hits: Arc<AtomicUsize>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let body = format!(r#"{{"access_token":"tok-{n}","expires_in":3600}}"#);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });
        (format!("http://{addr}/token"), handle)
    }

    #[tokio::test]
    async fn single_flight_caches_and_invalidate_refreshes() {
        let (pem, _) = test_keypair();
        let hits = Arc::new(AtomicUsize::new(0));
        let (url, server) = spawn_mock_oauth_server(Arc::clone(&hits)).await;
        let cache = Arc::new(FcmOAuthCache::with_token_endpoint(
            url,
            reqwest::Client::new(),
        ));
        let db = DatabaseId::new(1);

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let c = Arc::clone(&cache);
            let p = pem.clone();
            tasks.push(tokio::spawn(async move {
                c.get_token(db, 42, &p, "kid-1", "fcm@demo.iam.gserviceaccount.com")
                    .await
                    .expect("token")
            }));
        }
        for t in tasks {
            let tok = t.await.expect("join");
            assert_eq!(tok.as_str(), "tok-1");
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        cache.invalidate(db, 42);
        let tok2 = cache
            .get_token(db, 42, &pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
            .await
            .expect("refresh");
        assert_eq!(tok2.as_str(), "tok-2");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[tokio::test]
    async fn invalidate_during_inflight_refresh_skips_caching_stale_token() {
        let (pem, _) = test_keypair();
        let hits = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let hits_srv = Arc::clone(&hits);
        let started_srv = Arc::clone(&started);
        let release_srv = Arc::clone(&release);
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let n = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                if n == 1 {
                    started_srv.notify_one();
                    release_srv.notified().await;
                }
                let body = format!(r#"{{"access_token":"tok-{n}","expires_in":3600}}"#);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let cache = Arc::new(FcmOAuthCache::with_token_endpoint(
            format!("http://{addr}/token"),
            reqwest::Client::new(),
        ));
        let db = DatabaseId::new(1);
        let c = Arc::clone(&cache);
        let p = pem.clone();
        let inflight = tokio::spawn(async move {
            c.get_token(db, 42, &p, "kid-1", "fcm@demo.iam.gserviceaccount.com")
                .await
                .expect("inflight token")
        });

        started.notified().await;
        cache.invalidate(db, 42);
        release.notify_one();

        let tok1 = inflight.await.expect("join");
        assert_eq!(tok1.as_str(), "tok-1");

        // The invalidated in-flight response must not have repopulated the cache.
        let tok2 = cache
            .get_token(db, 42, &pem, "kid-1", "fcm@demo.iam.gserviceaccount.com")
            .await
            .expect("fresh token");
        assert_eq!(tok2.as_str(), "tok-2");
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.abort();
    }
}
