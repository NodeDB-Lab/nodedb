// SPDX-License-Identifier: Apache-2.0

//! `NativeClient` struct definition and connection/session helpers.

use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError, NodeDbResult};
use nodedb_types::protocol::AuthMethod;
use nodedb_types::result::QueryResult;

use super::super::pool::{OwnedPooledConnection, Pool, PoolConfig, PooledConnection};

#[derive(Default)]
pub(super) struct PinnedSession {
    pub(super) conn: Option<OwnedPooledConnection>,
    pub(super) in_tx: bool,
    pub(super) has_session_params: bool,
    pub(super) tx_lost: bool,
}

impl PinnedSession {
    /// Discard a pinned connection left tainted (e.g. cancelled RPC or framing error).
    pub(super) fn purge_if_tainted(&mut self) {
        if self.conn.as_ref().is_some_and(|c| c.is_tainted()) {
            if let Some(c) = self.conn.take() {
                c.discard();
            }
            if self.in_tx {
                self.tx_lost = true;
            }
            self.in_tx = false;
            self.has_session_params = false;
        }
    }

    /// Discard the pinned connection and reset session tracking on auth, connection, or taint errors.
    pub(super) fn discard_if_fatal(&mut self, e: &NodeDbError) {
        let tainted = self.conn.as_ref().is_some_and(|c| c.is_tainted());
        if tainted || e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(e) {
            if let Some(c) = self.conn.take() {
                c.discard();
            }
            if self.in_tx {
                self.tx_lost = true;
            }
            self.in_tx = false;
            self.has_session_params = false;
        }
    }

    /// Update pinning state after a transaction-terminating `commit` or `rollback`.
    pub(super) fn finish_tx(&mut self, res: NodeDbResult<()>) -> NodeDbResult<()> {
        self.in_tx = false;
        match res {
            Ok(()) => {
                if !self.has_session_params {
                    self.conn = None;
                }
                Ok(())
            }
            Err(e) => {
                self.discard_if_fatal(&e);
                if !self.has_session_params {
                    self.conn = None;
                }
                Err(e)
            }
        }
    }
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
        pinned.purge_if_tainted();
        pinned.tx_lost = false;
        let res = match pinned.conn.as_mut() {
            Some(c) => c,
            None => pinned.conn.insert(self.pool.acquire_owned().await?),
        }
        .begin()
        .await;
        match res {
            Ok(()) => {
                pinned.in_tx = true;
                Ok(())
            }
            Err(e) => {
                pinned.discard_if_fatal(&e);
                if !pinned.in_tx && !pinned.has_session_params {
                    pinned.conn = None;
                }
                Err(e)
            }
        }
    }

    /// Commit the current transaction on the pinned session connection (non-retried; discards on auth/connection error).
    pub async fn commit(&self) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        pinned.purge_if_tainted();
        if pinned.tx_lost {
            pinned.tx_lost = false;
            return Err(NodeDbError::sync_connection_failed(
                "pinned transaction connection was lost",
            ));
        }
        if let Some(ref mut conn) = pinned.conn {
            let res = conn.commit().await;
            return pinned.finish_tx(res);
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
        pinned.purge_if_tainted();
        if pinned.tx_lost {
            pinned.tx_lost = false;
            return Ok(());
        }
        if let Some(ref mut conn) = pinned.conn {
            let res = conn.rollback().await;
            return pinned.finish_tx(res);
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
        pinned.purge_if_tainted();
        if pinned.tx_lost {
            return Err(NodeDbError::sync_connection_failed(
                "pinned transaction connection was lost",
            ));
        }
        let res = match pinned.conn.as_mut() {
            Some(c) => c,
            None => pinned.conn.insert(self.pool.acquire_owned().await?),
        }
        .set_parameter(key, value)
        .await;
        match res {
            Ok(()) => {
                pinned.has_session_params = true;
                Ok(())
            }
            Err(e) => {
                pinned.discard_if_fatal(&e);
                if !pinned.in_tx && !pinned.has_session_params {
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
        pinned_guard.purge_if_tainted();
        if pinned_guard.tx_lost {
            Err(::nodedb_types::error::NodeDbError::sync_connection_failed(
                "pinned transaction connection was lost",
            ))
        } else if let Some(ref mut $conn) = pinned_guard.conn {
            match { $body } {
                Ok(res) => Ok(res),
                Err(e) => {
                    pinned_guard.discard_if_fatal(&e);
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
#[path = "core_test_mock.rs"]
mod test_mock;

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "core_pin_tests.rs"]
mod pin_tests;
