// SPDX-License-Identifier: Apache-2.0

//! Configuration and negotiated metadata types for [`super::pool::Pool`].

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use nodedb_types::protocol::{AuthMethod, Limits};

use super::token_provider::TokenProvider;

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
    /// Proactive JWT expiry skew leeway in seconds (default: 30).
    /// Tokens with `exp <= now + leeway` are refreshed before reuse/connect.
    pub token_expiry_leeway_secs: u64,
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
            .field("token_expiry_leeway_secs", &self.token_expiry_leeway_secs)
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
            token_expiry_leeway_secs: 30,
        }
    }

    /// Attach a dynamic [`TokenProvider`] for OIDC bearer token acquisition
    /// and automatic refresh on `AUTH_EXPIRED`.
    pub fn with_token_provider(mut self, provider: Arc<dyn TokenProvider>) -> Self {
        self.token_provider = Some(provider);
        self
    }

    /// Set the proactive JWT expiry skew leeway in seconds.
    pub fn token_expiry_leeway_secs(mut self, secs: u64) -> Self {
        self.token_expiry_leeway_secs = secs;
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
