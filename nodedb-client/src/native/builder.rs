// SPDX-License-Identifier: Apache-2.0

//! Fluent builder for `NativeClient` connections.
//!
//! ```rust,ignore
//! let client = ConnectionBuilder::new("127.0.0.1:6433")
//!     .username("alice")
//!     .password("s3cr3t")
//!     .database("analytics")
//!     .max_connections(20)
//!     .build()?;
//! # Ok::<(), nodedb_types::error::NodeDbError>(())
//! ```

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::AuthMethod;

use super::client::NativeClient;
use super::connection::TlsConfig;
use super::pool::PoolConfig;
use super::token_provider::TokenProvider;

/// Fluent builder for a [`NativeClient`] connection.
///
/// Call [`build`](Self::build) to construct the client once all options
/// have been set.
#[derive(Default)]
pub struct ConnectionBuilder {
    addr: Option<String>,
    username: Option<String>,
    password: Option<String>,
    api_key: Option<String>,
    bearer_token: Option<String>,
    oidc_provider: Option<String>,
    token_provider: Option<Arc<dyn TokenProvider>>,
    database: Option<String>,
    max_connections: Option<usize>,
    connect_timeout: Option<Duration>,
    idle_timeout: Option<Duration>,
    tls: Option<TlsConfig>,
}

impl fmt::Debug for ConnectionBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionBuilder")
            .field("addr", &self.addr)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("api_key", &self.api_key.as_ref().map(|_| "[REDACTED]"))
            .field(
                "bearer_token",
                &self.bearer_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("oidc_provider", &self.oidc_provider)
            .field(
                "token_provider",
                &self.token_provider.as_ref().map(|_| "<TokenProvider>"),
            )
            .field("database", &self.database)
            .field("max_connections", &self.max_connections)
            .field("connect_timeout", &self.connect_timeout)
            .field("idle_timeout", &self.idle_timeout)
            .field("tls", &self.tls)
            .finish()
    }
}

impl ConnectionBuilder {
    /// Start building a connection to `addr` (e.g. `"127.0.0.1:6433"`).
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: Some(addr.into()),
            ..Default::default()
        }
    }

    /// Set the username for trust or password authentication.
    pub fn username(mut self, username: impl Into<String>) -> Self {
        self.username = Some(username.into());
        self
    }

    /// Set the password (enables SCRAM-SHA-256 / cleartext authentication).
    pub fn password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// Set an API key token (enables API key authentication).
    pub fn api_key(mut self, token: impl Into<String>) -> Self {
        self.api_key = Some(token.into());
        self
    }

    /// Set a static OIDC bearer token.
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Set an OIDC provider name hint alongside [`bearer_token`](Self::bearer_token)
    /// or [`token_provider`](Self::token_provider).
    pub fn oidc_provider(mut self, provider: impl Into<String>) -> Self {
        self.oidc_provider = Some(provider.into());
        self
    }

    /// Set a dynamic [`TokenProvider`] for OIDC bearer token acquisition and refresh.
    pub fn token_provider(mut self, provider: Arc<dyn TokenProvider>) -> Self {
        self.token_provider = Some(provider);
        self
    }

    /// Set an async closure as the dynamic [`TokenProvider`].
    pub fn token_provider_fn<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = NodeDbResult<String>> + Send,
    {
        self.token_provider = Some(Arc::new(f));
        self
    }

    /// Set the target database name.
    ///
    /// The database name is sent in the auth handshake frame so every
    /// connection in the pool executes within this database context.
    /// Equivalent to `psql -d <name>` for the native protocol.
    pub fn database(mut self, name: impl Into<String>) -> Self {
        self.database = Some(name.into());
        self
    }

    /// Set the maximum number of pooled connections (default: 10).
    pub fn max_connections(mut self, n: usize) -> Self {
        self.max_connections = Some(n);
        self
    }

    /// Set the connection timeout (default: 5 seconds).
    pub fn connect_timeout(mut self, d: Duration) -> Self {
        self.connect_timeout = Some(d);
        self
    }

    /// Set the idle connection timeout (default: 5 minutes).
    pub fn idle_timeout(mut self, d: Duration) -> Self {
        self.idle_timeout = Some(d);
        self
    }

    /// Configure TLS.
    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Build the `NativeClient`.
    ///
    /// The connection address falls back to `127.0.0.1:6433` when unset —
    /// that is a convenience default, not a security decision. Identity is
    /// the one option with no default: trust auth is passwordless, so a
    /// defaulted username would silently authenticate as whatever that
    /// default happened to be (privilege escalation by omission). Callers
    /// must supply either [`api_key`](Self::api_key) (which carries its own
    /// identity via the token) or [`username`](Self::username) — do not
    /// reintroduce a fallback for either. Never add a default for `addr`
    /// beyond the existing one either; keep the two concerns separate.
    ///
    /// # Errors
    ///
    /// Returns an error if neither `api_key` nor `username` was set.
    pub fn build(self) -> NodeDbResult<NativeClient> {
        let addr = self.addr.unwrap_or_else(|| "127.0.0.1:6433".to_string());
        let ResolvedAuth {
            method,
            token_provider,
        } = resolve_auth_source(
            self.username,
            self.password,
            self.api_key,
            self.bearer_token,
            self.oidc_provider,
            self.token_provider,
        )?;

        // `PoolConfig::new` already carries the identity (`method`, always
        // built above — never omitted) plus this crate's tuning defaults;
        // only override the tuning fields the caller actually set.
        let default_config = PoolConfig::new(addr, method);

        let config = PoolConfig {
            database: self.database,
            max_size: self.max_connections.unwrap_or(default_config.max_size),
            connect_timeout: self
                .connect_timeout
                .unwrap_or(default_config.connect_timeout),
            idle_timeout: self.idle_timeout.unwrap_or(default_config.idle_timeout),
            tls: self.tls.unwrap_or_default(),
            token_provider,
            ..default_config
        };

        Ok(NativeClient::new(config))
    }
}

struct ResolvedAuth {
    method: AuthMethod,
    token_provider: Option<Arc<dyn TokenProvider>>,
}

/// Resolve and validate mutually exclusive authentication inputs into an
/// [`AuthMethod`] and optional dynamic [`TokenProvider`].
fn resolve_auth_source(
    username: Option<String>,
    password: Option<String>,
    api_key: Option<String>,
    bearer_token: Option<String>,
    oidc_provider: Option<String>,
    token_provider: Option<Arc<dyn TokenProvider>>,
) -> NodeDbResult<ResolvedAuth> {
    let has_user_creds = username.is_some() || password.is_some();
    let has_api_key = api_key.is_some();
    let has_bearer = bearer_token.is_some();
    let has_provider = token_provider.is_some();

    let source_count = usize::from(has_user_creds)
        + usize::from(has_api_key)
        + usize::from(has_bearer)
        + usize::from(has_provider);

    if source_count > 1 {
        return Err(NodeDbError::config(
            "conflicting authentication methods configured: specify only one of username/password, api_key, bearer_token, or token_provider",
        ));
    }

    if oidc_provider.is_some() && !has_bearer && !has_provider {
        return Err(NodeDbError::config(if source_count > 0 {
            "conflicting authentication methods configured: oidc_provider requires .bearer_token(...) or .token_provider(...)"
        } else {
            "no authentication identity configured: oidc_provider requires .bearer_token(...) or .token_provider(...)"
        }));
    }

    if let Some(provider) = token_provider {
        return Ok(ResolvedAuth {
            method: AuthMethod::OidcBearer {
                token: String::new(),
                provider: oidc_provider,
            },
            token_provider: Some(provider),
        });
    }

    if let Some(token) = bearer_token {
        return Ok(ResolvedAuth {
            method: AuthMethod::OidcBearer {
                token,
                provider: oidc_provider,
            },
            token_provider: None,
        });
    }

    if let Some(token) = api_key {
        return Ok(ResolvedAuth {
            method: AuthMethod::ApiKey { token },
            token_provider: None,
        });
    }

    let username = username.ok_or_else(|| {
        NodeDbError::config(
            "no authentication identity configured: call .username(...), .api_key(...), .bearer_token(...), or .token_provider(...)",
        )
    })?;
    let method = match password {
        Some(password) => AuthMethod::Password { username, password },
        None => AuthMethod::Trust { username },
    };
    Ok(ResolvedAuth {
        method,
        token_provider: None,
    })
}

#[cfg(test)]
#[path = "builder_tests.rs"]
mod tests;
