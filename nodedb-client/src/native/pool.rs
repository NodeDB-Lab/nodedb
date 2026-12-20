// SPDX-License-Identifier: Apache-2.0

//! Bounded connection pool for native protocol connections.
//!
//! Uses a semaphore for max-size enforcement and a std::sync::Mutex
//! idle queue (so Drop can return connections synchronously).
//! Health checks (ping) are performed on idle connections before
//! handing them out.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nodedb_types::error::{ErrorCode, NodeDbError, NodeDbResult};
use nodedb_types::protocol::AuthMethod;
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore, SemaphorePermit};

use super::connection::NativeConnection;
pub use super::pool_config::{NegotiatedMeta, PoolConfig};
use super::token_provider::{now_unix_secs, parse_jwt_exp};
use crate::tls::build_tls_client_config;

struct IdleConn {
    conn: NativeConnection,
    auth_gen: u64,
    token_exp: Option<u64>,
}

/// Shared state for idle connection return and auth-generation tracking.
///
/// Uses `std::sync::Mutex` (not tokio) for `idle` so `Drop` can return
/// connections synchronously without spawning async tasks.
struct PoolInner {
    idle: Mutex<VecDeque<IdleConn>>,
    /// Negotiated metadata from the first handshake.
    meta: Mutex<Option<NegotiatedMeta>>,
    max_size: usize,
    auth_gen: AtomicU64,
    /// Serialises token refresh and records the latest refreshed generation.
    refresh_lock: tokio::sync::Mutex<u64>,
    /// Latest `(token, auth_gen, token_exp)` obtained from `token_provider`.
    cached_token: Mutex<Option<(String, u64, Option<u64>)>>,
    /// Cached TLS client config so CA/system roots are parsed once per pool.
    tls_config: OnceCell<Arc<tokio_rustls::rustls::ClientConfig>>,
}

/// A bounded pool of `NativeConnection` instances.
pub struct Pool {
    config: PoolConfig,
    inner: Arc<PoolInner>,
    semaphore: Arc<Semaphore>,
}

impl Pool {
    /// Create a new pool with the given configuration.
    pub fn new(config: PoolConfig) -> Self {
        let max_size = config.max_size;
        let semaphore = Arc::new(Semaphore::new(max_size));
        Self {
            config,
            inner: Arc::new(PoolInner {
                idle: Mutex::new(VecDeque::new()),
                meta: Mutex::new(None),
                max_size,
                auth_gen: AtomicU64::new(0),
                refresh_lock: tokio::sync::Mutex::new(0),
                cached_token: Mutex::new(None),
                tls_config: OnceCell::new(),
            }),
            semaphore,
        }
    }

    /// Returns the negotiated connection metadata from the first handshake, or
    /// `None` if no connection has been established yet.
    pub fn negotiated_meta(&self) -> Option<NegotiatedMeta> {
        self.inner
            .meta
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn has_token_provider(&self) -> bool {
        self.config.token_provider.is_some()
    }

    pub(super) fn max_auth_retries(&self) -> usize {
        self.config.max_auth_retries
    }

    #[cfg(test)]
    pub(super) fn idle_len(&self) -> usize {
        self.inner
            .idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    #[cfg(test)]
    pub(super) fn auth_generation(&self) -> u64 {
        self.inner.auth_gen.load(Ordering::Acquire)
    }

    /// Acquire an idle or fresh connection (blocking if `max_size` are busy).
    pub async fn acquire(&self) -> NodeDbResult<PooledConnection<'_>> {
        self.acquire_inner(self.config.max_auth_retries > 0).await
    }

    /// Acquire an owned idle or fresh connection (blocking if `max_size` are busy).
    pub(super) async fn acquire_owned(&self) -> NodeDbResult<OwnedPooledConnection> {
        let permit = tokio::time::timeout(
            self.config.connect_timeout,
            Arc::clone(&self.semaphore).acquire_owned(),
        )
        .await
        .map_err(|_| NodeDbError::sync_connection_failed("pool acquire timeout"))?
        .map_err(|_| NodeDbError::sync_connection_failed("pool closed"))?;
        let (conn, auth_gen, token_exp) = self
            .acquire_conn_parts(self.config.max_auth_retries > 0)
            .await?;
        Ok(PoolGuard::new(
            conn,
            auth_gen,
            token_exp,
            &self.inner,
            permit,
        ))
    }

    async fn connect_and_auth(
        &self,
        allow_auth_refresh: bool,
        auth_refreshed: &mut bool,
    ) -> NodeDbResult<(NativeConnection, u64, Option<u64>)> {
        let tls_client_config = if self.config.tls.enabled {
            Some(
                self.inner
                    .tls_config
                    .get_or_try_init(|| async {
                        build_tls_client_config(&self.config.tls).map(Arc::new)
                    })
                    .await?
                    .clone(),
            )
        } else {
            None
        };

        loop {
            let (auth_method, conn_gen, token_exp) = self
                .resolve_connect_auth(allow_auth_refresh, auth_refreshed)
                .await?;
            let addr = self.config.addr.clone();
            let server_name = self.config.tls.server_name.clone();
            let tls_cfg = tls_client_config.clone();
            let timeout = self.config.connect_timeout;
            let mut conn = tokio::time::timeout(timeout, async move {
                if let Some(cfg) = tls_cfg {
                    NativeConnection::connect_tls_with_config(&addr, cfg, server_name.as_deref())
                        .await
                } else {
                    NativeConnection::connect(&addr).await
                }
            })
            .await
            .map_err(|_| NodeDbError::sync_connection_failed("connect timeout"))??;

            // `NativeConnection::connect` already performed the handshake.
            match conn
                .authenticate(auth_method, self.config.database.as_deref())
                .await
            {
                Ok(()) => return Ok((conn, conn_gen, token_exp)),
                Err(e)
                    if (e.code() == ErrorCode::AUTH_EXPIRED
                        || e.code() == ErrorCode::AUTHENTICATION_FAILED)
                        && allow_auth_refresh
                        && !*auth_refreshed
                        && self.config.token_provider.is_some() =>
                {
                    drop(conn);
                    *auth_refreshed = true;
                    self.refresh_token_if_stale(conn_gen).await?;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Dial a dedicated, authenticated [`NativeConnection`] using this pool's
    /// config/TLS/handshake/auth without acquiring the pool semaphore.
    /// Used by long-lived push subscriptions so they never starve RPCs.
    pub(crate) async fn dial_dedicated(&self) -> NodeDbResult<NativeConnection> {
        let mut auth_refreshed = false;
        let (conn, _conn_gen, _token_exp) =
            self.connect_and_auth(true, &mut auth_refreshed).await?;
        Ok(conn)
    }

    /// Acquire a connection without refreshing on `AUTH_EXPIRED` (for commit/rollback).
    pub(super) async fn acquire_no_refresh(&self) -> NodeDbResult<PooledConnection<'_>> {
        self.acquire_inner(false).await
    }

    /// Discard a stale connection, refresh the bearer token (coalescing across
    /// concurrent callers on the same or older generation), purge older idle
    /// connections, and acquire a fresh connection.
    pub async fn refresh_and_acquire<'a>(
        &'a self,
        stale: PooledConnection<'_>,
    ) -> NodeDbResult<PooledConnection<'a>> {
        let stale_gen = stale.auth_gen();
        stale.discard();
        self.refresh_token_if_stale(stale_gen).await?;
        self.acquire_inner(false).await
    }

    async fn acquire_inner(&self, allow_auth_refresh: bool) -> NodeDbResult<PooledConnection<'_>> {
        let permit = tokio::time::timeout(self.config.connect_timeout, self.semaphore.acquire())
            .await
            .map_err(|_| NodeDbError::sync_connection_failed("pool acquire timeout"))?
            .map_err(|_| NodeDbError::sync_connection_failed("pool closed"))?;
        let (conn, auth_gen, token_exp) = self.acquire_conn_parts(allow_auth_refresh).await?;
        Ok(PoolGuard::new(
            conn,
            auth_gen,
            token_exp,
            &self.inner,
            permit,
        ))
    }

    async fn acquire_conn_parts(
        &self,
        mut allow_auth_refresh: bool,
    ) -> NodeDbResult<(NativeConnection, u64, Option<u64>)> {
        let mut auth_refreshed = false;

        loop {
            let current_gen = self.inner.auth_gen.load(Ordering::Acquire);
            let idle_conn = {
                let mut idle = self.inner.idle.lock().unwrap_or_else(|e| e.into_inner());
                let mut found = None;
                while let Some(entry) = idle.pop_front() {
                    if entry.auth_gen >= current_gen {
                        found = Some(entry);
                        break;
                    }
                }
                found
            };

            let Some(mut entry) = idle_conn else {
                break;
            };

            let leeway = self.config.token_expiry_leeway_secs;
            if entry
                .token_exp
                .is_some_and(|exp| exp <= now_unix_secs().saturating_add(leeway))
                && allow_auth_refresh
                && !auth_refreshed
                && self.config.token_provider.is_some()
            {
                auth_refreshed = true;
                let new_gen = self.refresh_token_if_stale(entry.auth_gen).await?;
                if let Some((token, tok_gen, tok_exp)) = self.cached_token()
                    && tok_gen == new_gen
                {
                    let auth_method = self.oidc_auth(token);
                    if entry
                        .conn
                        .reauth(auth_method, self.config.database.as_deref())
                        .await
                        .is_ok()
                    {
                        return Ok((entry.conn, new_gen, tok_exp));
                    }
                }
                drop(entry.conn);
                continue;
            }

            match entry.conn.ping().await {
                Ok(()) => {
                    return Ok((entry.conn, entry.auth_gen, entry.token_exp));
                }
                Err(e) if e.code() == ErrorCode::AUTH_EXPIRED => {
                    drop(entry.conn);
                    if allow_auth_refresh && !auth_refreshed && self.config.token_provider.is_some()
                    {
                        self.refresh_token_if_stale(entry.auth_gen).await?;
                        allow_auth_refresh = false;
                        auth_refreshed = true;
                        continue;
                    }
                    return Err(e);
                }
                Err(_) => {}
            }
        }

        let (conn, conn_gen, token_exp) = self
            .connect_and_auth(allow_auth_refresh, &mut auth_refreshed)
            .await?;

        // Capture negotiated metadata from the first handshake.
        {
            let mut meta = self.inner.meta.lock().unwrap_or_else(|e| e.into_inner());
            if meta.is_none() {
                *meta = Some(NegotiatedMeta {
                    proto_version: conn.proto_version,
                    capabilities: conn.capabilities,
                    server_version: conn.server_version.clone(),
                    limits: conn.limits.clone(),
                });
            }
        }

        Ok((conn, conn_gen, token_exp))
    }

    async fn resolve_connect_auth(
        &self,
        allow_auth_refresh: bool,
        auth_refreshed: &mut bool,
    ) -> NodeDbResult<(AuthMethod, u64, Option<u64>)> {
        let Some(provider) = &self.config.token_provider else {
            let auth_gen = self.inner.auth_gen.load(Ordering::Acquire);
            return Ok((self.config.auth.clone(), auth_gen, None));
        };

        let (mut token, mut auth_gen, mut exp) = if let Some(cached) = self.cached_token() {
            cached
        } else {
            let mut guard = self.inner.refresh_lock.lock().await;
            if let Some(cached) = self.cached_token() {
                cached
            } else {
                let token = provider.token().await?;
                let exp = parse_jwt_exp(&token);
                let auth_gen = self.inner.auth_gen.load(Ordering::Acquire);
                *guard = auth_gen;
                *self
                    .inner
                    .cached_token
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = Some((token.clone(), auth_gen, exp));
                (token, auth_gen, exp)
            }
        };

        let leeway = self.config.token_expiry_leeway_secs;
        if exp.is_some_and(|e| e <= now_unix_secs().saturating_add(leeway))
            && allow_auth_refresh
            && !*auth_refreshed
        {
            *auth_refreshed = true;
            self.refresh_token_if_stale(auth_gen).await?;
            if let Some(fresh) = self.cached_token() {
                (token, auth_gen, exp) = fresh;
            }
        }

        Ok((self.oidc_auth(token), auth_gen, exp))
    }

    fn cached_token(&self) -> Option<(String, u64, Option<u64>)> {
        self.inner
            .cached_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    async fn refresh_token_if_stale(&self, stale_gen: u64) -> NodeDbResult<u64> {
        let provider = self.config.token_provider.as_ref().ok_or_else(|| {
            NodeDbError::auth_expired("authentication expired and no token_provider configured")
        })?;

        let mut guard = self.inner.refresh_lock.lock().await;
        let current_gen = self.inner.auth_gen.load(Ordering::Acquire);
        if *guard > stale_gen || current_gen > stale_gen {
            return Ok(current_gen);
        }

        let new_token = provider.refresh_token().await?;
        let exp = parse_jwt_exp(&new_token);
        let new_gen = current_gen + 1;
        *self
            .inner
            .cached_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((new_token, new_gen, exp));
        self.inner.auth_gen.store(new_gen, Ordering::Release);
        *guard = new_gen;
        self.inner
            .idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|entry| entry.auth_gen >= new_gen);

        Ok(new_gen)
    }

    fn oidc_auth(&self, token: String) -> AuthMethod {
        let provider = match &self.config.auth {
            AuthMethod::OidcBearer { provider, .. } => provider.clone(),
            _ => None,
        };
        AuthMethod::OidcBearer { token, provider }
    }
}

/// A connection taken from the pool, held with its pool permit `P`.
///
/// Returns to the idle queue synchronously on drop (no spawned tasks) unless
/// [`discard`](Self::discard) is called or the pool's auth generation advanced.
pub struct PoolGuard<P> {
    conn: Option<NativeConnection>,
    auth_gen: u64,
    token_exp: Option<u64>,
    inner: Arc<PoolInner>,
    _permit: P,
}

/// A connection borrowed from the pool for one call.
pub type PooledConnection<'a> = PoolGuard<SemaphorePermit<'a>>;

/// An owned connection borrowed from the pool without borrowing `&Pool`.
///
/// Used to pin a connection across transaction or session-parameter lifetime
/// on [`super::client::NativeClient`].
pub(super) type OwnedPooledConnection = PoolGuard<OwnedSemaphorePermit>;

impl<P> PoolGuard<P> {
    fn new(
        conn: NativeConnection,
        auth_gen: u64,
        token_exp: Option<u64>,
        inner: &Arc<PoolInner>,
        permit: P,
    ) -> Self {
        Self {
            conn: Some(conn),
            auth_gen,
            token_exp,
            inner: Arc::clone(inner),
            _permit: permit,
        }
    }

    /// Auth generation under which this connection was authenticated.
    pub fn auth_gen(&self) -> u64 {
        self.auth_gen
    }

    /// Discard this connection without returning it to the idle queue,
    /// releasing its semaphore permit immediately.
    pub fn discard(mut self) {
        self.conn = None;
    }
}

impl<P> std::ops::Deref for PoolGuard<P> {
    type Target = NativeConnection;
    fn deref(&self) -> &NativeConnection {
        self.conn.as_ref().expect("connection taken")
    }
}

impl<P> std::ops::DerefMut for PoolGuard<P> {
    fn deref_mut(&mut self) -> &mut NativeConnection {
        self.conn.as_mut().expect("connection taken")
    }
}

impl<P> Drop for PoolGuard<P> {
    fn drop(&mut self) {
        return_conn_to_idle(&self.inner, self.conn.take(), self.auth_gen, self.token_exp);
    }
}

fn return_conn_to_idle(
    inner: &PoolInner,
    conn: Option<NativeConnection>,
    auth_gen: u64,
    token_exp: Option<u64>,
) {
    if let Some(conn) = conn {
        if conn.is_tainted() || auth_gen < inner.auth_gen.load(Ordering::Acquire) {
            return;
        }
        // Synchronous return to idle queue — no async, no spawned tasks.
        let mut idle = inner.idle.lock().unwrap_or_else(|e| e.into_inner());
        // Re-check auth_gen under the idle lock so a concurrent refresh's
        // retain() cannot miss this connection.
        if auth_gen < inner.auth_gen.load(Ordering::Acquire) {
            return;
        }
        if idle.len() < inner.max_size {
            idle.push_back(IdleConn {
                conn,
                auth_gen,
                token_exp,
            });
        }
        // else: too many idle connections — drop this one.
    }
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod tests;
