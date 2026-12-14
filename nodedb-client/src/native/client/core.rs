// SPDX-License-Identifier: Apache-2.0

//! `NativeClient` struct definition and connection/session helpers.

use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError, NodeDbResult};
use nodedb_types::protocol::AuthMethod;
use nodedb_types::result::QueryResult;

use super::super::pool::{OwnedPooledConnection, Pool, PoolConfig, PooledConnection};

#[derive(Default)]
pub(super) struct PinnedSession {
    conn: Option<OwnedPooledConnection>,
    in_tx: bool,
    has_session_params: bool,
}

/// Native protocol client for NodeDB.
///
/// Connects via the binary MessagePack protocol. Supports all operations:
/// SQL, DDL, direct Data Plane ops, transactions, session parameters.
pub struct NativeClient {
    pub(in crate::native) pool: Pool,
    pub(super) pinned: tokio::sync::Mutex<PinnedSession>,
}

impl NativeClient {
    /// Create a client with the given pool configuration.
    pub fn new(config: PoolConfig) -> Self {
        Self {
            pool: Pool::new(config),
            pinned: tokio::sync::Mutex::new(PinnedSession::default()),
        }
    }

    /// Connect to a NodeDB server, authenticating as `auth`.
    ///
    /// The identity is a required argument, not a default: trust
    /// authentication is passwordless, so a default identity would let a
    /// caller who forgot to configure auth connect as whatever account the
    /// default names — privilege escalation by omission. Use
    /// [`PoolConfig::new`] plus [`NativeClient::new`] directly if other pool
    /// tuning (max size, timeouts, TLS, database) needs to be non-default too.
    pub fn connect_as(addr: &str, auth: AuthMethod) -> Self {
        Self::new(PoolConfig::new(addr, auth))
    }

    /// Recover from a pooled-connection error:
    /// - `AUTH_EXPIRED`: refreshes the token via `Pool::refresh_and_acquire`
    ///   (coalesced across concurrent tasks) up to `max_auth_retries`;
    ///   otherwise discards the expired connection.
    /// - Connection-level I/O failures: discards the broken socket and retries once.
    pub(super) async fn recover_pooled_conn<'a>(
        &'a self,
        conn: PooledConnection<'_>,
        err: NodeDbError,
        auth_retries: &mut usize,
        conn_retried: &mut bool,
    ) -> NodeDbResult<PooledConnection<'a>> {
        if err.code() == ErrorCode::AUTH_EXPIRED {
            if self.pool.has_token_provider() && *auth_retries < self.pool.max_auth_retries() {
                *auth_retries += 1;
                return self.pool.refresh_and_acquire(conn).await;
            }
            conn.discard();
            return Err(err);
        }
        if is_connection_error(&err) {
            conn.discard();
            if !*conn_retried {
                *conn_retried = true;
                return self.pool.acquire().await;
            }
            return Err(err);
        }
        Err(err)
    }

    /// Execute a SQL query and return structured results.
    ///
    /// Retries once with a fresh connection on I/O failure and transparently
    /// refreshes expired OIDC bearer tokens when a `TokenProvider` is attached.
    pub async fn query(&self, sql: &str) -> NodeDbResult<QueryResult> {
        with_pooled_conn!(self, |conn| conn.execute_sql(sql).await)
    }

    /// Execute a DDL command.
    pub async fn ddl(&self, sql: &str) -> NodeDbResult<QueryResult> {
        with_pooled_conn!(self, |conn| conn.execute_ddl(sql).await)
    }

    /// Begin a transaction on the pinned session connection.
    pub async fn begin(&self) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        if pinned.conn.is_none() {
            pinned.conn = Some(self.pool.acquire_owned().await?);
        }
        let res = pinned.conn.as_mut().expect("pinned conn").begin().await;
        match res {
            Ok(()) => {
                pinned.in_tx = true;
                Ok(())
            }
            Err(e) => {
                if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) {
                    if let Some(c) = pinned.conn.take() {
                        c.discard();
                    }
                    pinned.in_tx = false;
                    pinned.has_session_params = false;
                } else if !pinned.in_tx && !pinned.has_session_params {
                    pinned.conn = None;
                }
                Err(e)
            }
        }
    }

    /// Commit the current transaction on the pinned session connection (non-retried; discards on auth/connection error).
    pub async fn commit(&self) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        if let Some(ref mut conn) = pinned.conn {
            let res = conn.commit().await;
            pinned.in_tx = false;
            match res {
                Ok(()) => {
                    if !pinned.has_session_params {
                        pinned.conn = None;
                    }
                    return Ok(());
                }
                Err(e) if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) => {
                    if let Some(c) = pinned.conn.take() {
                        c.discard();
                    }
                    pinned.has_session_params = false;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        drop(pinned);
        let mut conn = self.pool.acquire_no_refresh().await?;
        match conn.commit().await {
            Ok(()) => Ok(()),
            Err(e) if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) => {
                conn.discard();
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Rollback the current transaction on the pinned session connection (non-retried; discards on auth/connection error).
    pub async fn rollback(&self) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        if let Some(ref mut conn) = pinned.conn {
            let res = conn.rollback().await;
            pinned.in_tx = false;
            match res {
                Ok(()) => {
                    if !pinned.has_session_params {
                        pinned.conn = None;
                    }
                    return Ok(());
                }
                Err(e) if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) => {
                    if let Some(c) = pinned.conn.take() {
                        c.discard();
                    }
                    pinned.has_session_params = false;
                    return Err(e);
                }
                Err(e) => return Err(e),
            }
        }
        drop(pinned);
        let mut conn = self.pool.acquire_no_refresh().await?;
        match conn.rollback().await {
            Ok(()) => Ok(()),
            Err(e) if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) => {
                conn.discard();
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Set a session parameter on the pinned session connection.
    pub async fn set_parameter(&self, key: &str, value: &str) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        if pinned.conn.is_none() {
            pinned.conn = Some(self.pool.acquire_owned().await?);
        }
        let res = pinned
            .conn
            .as_mut()
            .expect("pinned conn")
            .set_parameter(key, value)
            .await;
        match res {
            Ok(()) => {
                pinned.has_session_params = true;
                Ok(())
            }
            Err(e) => {
                if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) {
                    if let Some(c) = pinned.conn.take() {
                        c.discard();
                    }
                    pinned.in_tx = false;
                    pinned.has_session_params = false;
                } else if !pinned.in_tx && !pinned.has_session_params {
                    pinned.conn = None;
                }
                Err(e)
            }
        }
    }

    /// Show a session parameter.
    pub async fn show_parameter(&self, key: &str) -> NodeDbResult<String> {
        with_pooled_conn!(self, |conn| conn.show_parameter(key).await)
    }

    /// Ping the server.
    pub async fn ping(&self) -> NodeDbResult<()> {
        with_pooled_conn!(self, |conn| conn.ping().await)
    }
}

macro_rules! __with_pooled_conn {
    ($client:expr, |$conn:ident| $body:expr) => {{
        let mut pinned_guard = $client.pinned.lock().await;
        if let Some(ref mut $conn) = pinned_guard.conn {
            match { $body } {
                Ok(res) => Ok(res),
                Err(e) => {
                    if e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(&e) {
                        if let Some(conn) = pinned_guard.conn.take() {
                            conn.discard();
                        }
                        pinned_guard.in_tx = false;
                        pinned_guard.has_session_params = false;
                    }
                    Err(e)
                }
            }
        } else {
            drop(pinned_guard);
            match $client.pool.acquire().await {
                Err(e) => Err(e),
                Ok(mut $conn) => {
                    let mut auth_retries = 0usize;
                    let mut conn_retried = false;
                    loop {
                        match { $body } {
                            Ok(res) => break Ok(res),
                            Err(e) => {
                                match $client
                                    .recover_pooled_conn(
                                        $conn,
                                        e,
                                        &mut auth_retries,
                                        &mut conn_retried,
                                    )
                                    .await
                                {
                                    Ok(next) => $conn = next,
                                    Err(err) => break Err(err),
                                }
                            }
                        }
                    }
                }
            }
        }
    }};
}
pub(super) use __with_pooled_conn as with_pooled_conn;

/// Check if an error is a connection-level failure (worth retrying).
pub(in crate::native) fn is_connection_error(e: &NodeDbError) -> bool {
    matches!(e.details(), ErrorDetails::SyncConnectionFailed)
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
