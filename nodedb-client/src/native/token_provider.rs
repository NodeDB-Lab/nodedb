// SPDX-License-Identifier: Apache-2.0

//! Dynamic bearer token acquisition and refresh for OIDC-authenticated pools.

use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use nodedb_types::error::NodeDbResult;
use serde::Deserialize;

/// Supplies OIDC bearer tokens on connection establishment and refreshes them
/// when the server rejects a session with `ErrorCode::AUTH_EXPIRED`.
#[async_trait]
pub trait TokenProvider: Send + Sync {
    /// Return a currently valid bearer token (may return a cached token).
    async fn token(&self) -> NodeDbResult<String>;

    /// Force-acquire a fresh bearer token after `AUTH_EXPIRED`.
    ///
    /// Defaults to calling [`token`](Self::token). Implementations that cache
    /// tokens should override this to bypass or invalidate their local cache.
    async fn refresh_token(&self) -> NodeDbResult<String> {
        self.token().await
    }
}

#[async_trait]
impl<F, Fut> TokenProvider for F
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = NodeDbResult<String>> + Send,
{
    async fn token(&self) -> NodeDbResult<String> {
        (self)().await
    }
}

#[derive(Deserialize)]
struct JwtExpClaim {
    exp: Option<u64>,
}

/// Extract the unverified `exp` claim (Unix seconds) from a JWT bearer token.
///
/// Returns `None` for non-JWT tokens, malformed base64url/JSON, or missing `exp`.
pub(super) fn parse_jwt_exp(token: &str) -> Option<u64> {
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload_b64 = parts.next()?;
    let _sig = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let payload_bytes = URL_SAFE_NO_PAD
        .decode(payload_b64.trim_end_matches('='))
        .ok()?;
    let claims: JwtExpClaim = sonic_rs::from_slice(&payload_bytes).ok()?;
    claims.exp
}

/// Current Unix timestamp in seconds.
pub(super) fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[tokio::test]
    async fn closure_implements_token_provider_with_refresh_default() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = Arc::clone(&calls);
        let provider: Arc<dyn TokenProvider> = Arc::new(move || {
            let n = calls_ref.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok(format!("tok-{n}")) }
        });

        assert_eq!(provider.token().await.unwrap(), "tok-1");
        assert_eq!(provider.refresh_token().await.unwrap(), "tok-2");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn parse_jwt_exp_extracts_valid_and_rejects_non_jwt() {
        let hdr = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256"}"#);
        let payload = URL_SAFE_NO_PAD.encode(br#"{"sub":"u1","exp":1893456000}"#);
        let jwt = format!("{hdr}.{payload}.sig");
        assert_eq!(parse_jwt_exp(&jwt), Some(1_893_456_000));

        let padded_payload = base64::engine::general_purpose::URL_SAFE.encode(br#"{"exp":42}"#);
        assert_eq!(
            parse_jwt_exp(&format!("{hdr}.{padded_payload}.s")),
            Some(42)
        );

        let no_exp = URL_SAFE_NO_PAD.encode(br#"{"sub":"u1"}"#);
        assert_eq!(parse_jwt_exp(&format!("{hdr}.{no_exp}.sig")), None);
        assert_eq!(parse_jwt_exp("opaque-token"), None);
        assert_eq!(parse_jwt_exp("a.b"), None);
        assert_eq!(parse_jwt_exp("a.b.c.d"), None);
        assert_eq!(parse_jwt_exp("a.!!!.c"), None);
    }
}
