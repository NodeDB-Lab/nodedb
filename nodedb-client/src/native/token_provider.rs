// SPDX-License-Identifier: Apache-2.0

//! Dynamic bearer token acquisition and refresh for OIDC-authenticated pools.

use async_trait::async_trait;
use nodedb_types::error::NodeDbResult;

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
}
