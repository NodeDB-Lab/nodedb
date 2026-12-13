// SPDX-License-Identifier: Apache-2.0

//! Bounded connection pool for native protocol connections.
//!
//! Uses a semaphore for max-size enforcement and a std::sync::Mutex
//! idle queue (so Drop can return connections synchronously).
//! Health checks (ping) are performed on idle connections before
//! handing them out.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nodedb_types::error::{ErrorCode, NodeDbError, NodeDbResult};
use nodedb_types::protocol::{AuthMethod, Limits};
use tokio::sync::{OnceCell, Semaphore, SemaphorePermit};

use super::connection::NativeConnection;
use super::token_provider::TokenProvider;
use crate::tls::build_tls_client_config;

/// Configuration for the connection pool.
///
/// There is no `Default` impl — construct via [`PoolConfig::new`], which
/// requires an explicit `auth` identity. See that constructor's doc comment
/// for why a defaulted identity is unsafe.
#[derive(Clone)]
pub struct PoolConfig {
    /// Server address (host:port).
    pub addr: String,
    /// Maximum number of connections.
    pub max_size: usize,
    /// Connection timeout.
    pub connect_timeout: Duration,
    /// Idle connection timeout (connections idle longer than this are dropped).
    pub idle_timeout: Duration,
    /// Authentication method. Required — no default identity (see
    /// [`PoolConfig::new`]).
    pub auth: AuthMethod,
    /// Target database name sent in the auth handshake frame.
    ///
    /// `None` means the server default (`"default"` / `DatabaseId::DEFAULT`).
    pub database: Option<String>,
    /// TLS configuration. Default: disabled.
    pub tls: super::connection::TlsConfig,
    /// Optional dynamic token provider for OIDC bearer refresh.
    pub token_provider: Option<Arc<dyn TokenProvider>>,
    /// Maximum auth-refresh retries per operation on `AUTH_EXPIRED` (default: 1).
    pub max_auth_retries: usize,
}

impl fmt::Debug for PoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct RedactedAuth<'a>(&'a AuthMethod);
        impl fmt::Debug for RedactedAuth<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self.0 {
                    AuthMethod::Trust { username } => {
                        f.debug_struct("Trust").field("username", username).finish()
                    }
                    AuthMethod::Password { username, .. } => f
                        .debug_struct("Password")
                        .field("username", username)
                        .field("password", &"[REDACTED]")
                        .finish(),
                    AuthMethod::ApiKey { .. } => f
                        .debug_struct("ApiKey")
                        .field("token", &"[REDACTED]")
                        .finish(),
                    AuthMethod::OidcBearer { provider, .. } => f
                        .debug_struct("OidcBearer")
                        .field("token", &"[REDACTED]")
                        .field("provider", provider)
                        .finish(),
                    _ => f.write_str("[REDACTED]"),
                }
            }
        }

        let tp_dbg = self.token_provider.as_ref().map(|_| "<TokenProvider>");
        f.debug_struct("PoolConfig")
            .field("addr", &self.addr)
            .field("max_size", &self.max_size)
            .field("connect_timeout", &self.connect_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("auth", &RedactedAuth(&self.auth))
            .field("database", &self.database)
            .field("tls", &self.tls)
            .field("token_provider", &tp_dbg)
            .field("max_auth_retries", &self.max_auth_retries)
            .finish()
    }
}

impl PoolConfig {
    /// Construct a pool configuration with an explicit address and auth identity.
    ///
    /// Intentionally has no `Default` impl: trust auth is passwordless, so a
    /// defaulted username would allow privilege escalation by omission.
    pub fn new(addr: impl Into<String>, auth: AuthMethod) -> Self {
        Self {
            addr: addr.into(),
            max_size: 10,
            connect_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(300),
            auth,
            database: None,
            tls: Default::default(),
            token_provider: None,
            max_auth_retries: 1,
        }
    }

    /// Attach a dynamic [`TokenProvider`] for OIDC bearer token acquisition
    /// and automatic refresh on `AUTH_EXPIRED`.
    pub fn with_token_provider(mut self, provider: Arc<dyn TokenProvider>) -> Self {
        self.token_provider = Some(provider);
        self
    }
}

/// Negotiated connection metadata from the first handshake performed by this pool.
#[derive(Debug, Clone, Default)]
pub struct NegotiatedMeta {
    pub proto_version: u16,
    pub capabilities: u64,
    pub server_version: String,
    pub limits: Limits,
}

struct IdleConn {
    conn: NativeConnection,
    auth_gen: u64,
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
    /// Latest `(token, auth_gen)` obtained from `token_provider`.
    cached_token: Mutex<Option<(String, u64)>>,
    /// Cached TLS client config so CA/system roots are parsed once per pool.
    tls_config: OnceCell<Arc<tokio_rustls::rustls::ClientConfig>>,
}

/// A bounded pool of `NativeConnection` instances.
pub struct Pool {
    config: PoolConfig,
    inner: Arc<PoolInner>,
    semaphore: Semaphore,
}

impl Pool {
    /// Create a new pool with the given configuration.
    pub fn new(config: PoolConfig) -> Self {
        let max_size = config.max_size;
        let semaphore = Semaphore::new(max_size);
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

    async fn acquire_inner(
        &self,
        mut allow_auth_refresh: bool,
    ) -> NodeDbResult<PooledConnection<'_>> {
        let permit = tokio::time::timeout(self.config.connect_timeout, self.semaphore.acquire())
            .await
            .map_err(|_| NodeDbError::sync_connection_failed("pool acquire timeout"))?
            .map_err(|_| NodeDbError::sync_connection_failed("pool closed"))?;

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

            match entry.conn.ping().await {
                Ok(()) => {
                    return Ok(PooledConnection {
                        conn: Some(entry.conn),
                        auth_gen: entry.auth_gen,
                        inner: Arc::clone(&self.inner),
                        _permit: permit,
                    });
                }
                Err(e) if e.code() == ErrorCode::AUTH_EXPIRED => {
                    drop(entry.conn);
                    if allow_auth_refresh && self.config.token_provider.is_some() {
                        self.refresh_token_if_stale(entry.auth_gen).await?;
                        allow_auth_refresh = false;
                        continue;
                    }
                    return Err(e);
                }
                Err(_) => {}
            }
        }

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

        let mut auth_refreshed = false;
        let (conn, conn_gen) = loop {
            let (auth_method, conn_gen) = self.resolve_connect_auth().await?;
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
                Ok(()) => break (conn, conn_gen),
                Err(e)
                    if e.code() == ErrorCode::AUTH_EXPIRED
                        && allow_auth_refresh
                        && !auth_refreshed
                        && self.config.token_provider.is_some() =>
                {
                    drop(conn);
                    auth_refreshed = true;
                    self.refresh_token_if_stale(conn_gen).await?;
                }
                Err(e) => return Err(e),
            }
        };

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

        Ok(PooledConnection {
            conn: Some(conn),
            auth_gen: conn_gen,
            inner: Arc::clone(&self.inner),
            _permit: permit,
        })
    }

    async fn resolve_connect_auth(&self) -> NodeDbResult<(AuthMethod, u64)> {
        let Some(provider) = &self.config.token_provider else {
            let auth_gen = self.inner.auth_gen.load(Ordering::Acquire);
            return Ok((self.config.auth.clone(), auth_gen));
        };

        if let Some((token, auth_gen)) = self.cached_token() {
            return Ok((self.oidc_auth(token), auth_gen));
        }

        let mut guard = self.inner.refresh_lock.lock().await;
        if let Some((token, auth_gen)) = self.cached_token() {
            return Ok((self.oidc_auth(token), auth_gen));
        }

        let token = provider.token().await?;
        let auth_gen = self.inner.auth_gen.load(Ordering::Acquire);
        *guard = auth_gen;
        *self
            .inner
            .cached_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((token.clone(), auth_gen));
        Ok((self.oidc_auth(token), auth_gen))
    }

    fn cached_token(&self) -> Option<(String, u64)> {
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
        let new_gen = current_gen + 1;
        *self
            .inner
            .cached_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((new_token, new_gen));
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

/// A connection borrowed from the pool.
///
/// Returns to the idle queue synchronously on drop (no spawned tasks) unless
/// [`discard`](Self::discard) is called or the pool's auth generation advanced.
pub struct PooledConnection<'a> {
    conn: Option<NativeConnection>,
    auth_gen: u64,
    inner: Arc<PoolInner>,
    _permit: SemaphorePermit<'a>,
}

impl PooledConnection<'_> {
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

impl std::ops::Deref for PooledConnection<'_> {
    type Target = NativeConnection;
    fn deref(&self) -> &NativeConnection {
        self.conn.as_ref().expect("connection taken")
    }
}

impl std::ops::DerefMut for PooledConnection<'_> {
    fn deref_mut(&mut self) -> &mut NativeConnection {
        self.conn.as_mut().expect("connection taken")
    }
}

impl Drop for PooledConnection<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if conn.is_tainted() || self.auth_gen < self.inner.auth_gen.load(Ordering::Acquire) {
                return;
            }
            // Synchronous return to idle queue — no async, no spawned tasks.
            let mut idle = self.inner.idle.lock().unwrap_or_else(|e| e.into_inner());
            // Re-check auth_gen under the idle lock so a concurrent refresh's
            // retain() cannot miss this connection.
            if self.auth_gen < self.inner.auth_gen.load(Ordering::Acquire) {
                return;
            }
            if idle.len() < self.inner.max_size {
                idle.push_back(IdleConn {
                    conn,
                    auth_gen: self.auth_gen,
                });
            }
            // else: too many idle connections — drop this one.
        }
    }
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod tests;
