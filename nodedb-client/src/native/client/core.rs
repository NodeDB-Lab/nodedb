// SPDX-License-Identifier: Apache-2.0

//! `NativeClient` struct definition and connection/session helpers.

use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError, NodeDbResult};
use nodedb_types::protocol::AuthMethod;
use nodedb_types::result::QueryResult;

use super::super::pool::{OwnedPooledConnection, Pool, PoolConfig, PooledConnection};
pub(super) use super::session_statement::{SessionExec, SessionSetting, SessionStatement};

/// The connection a transaction or a session setting pins, and its state.
///
/// After a pinned transaction's connection is lost, `tx_lost` refuses every
/// statement but `BEGIN`, `COMMIT` and `ROLLBACK`, as a server refuses
/// statements in an aborted transaction. `COMMIT` reports the loss.
/// `ROLLBACK` and `BEGIN` clear it.
#[derive(Default)]
pub(super) struct PinnedSession {
    pub(super) conn: Option<OwnedPooledConnection>,
    pub(super) in_tx: bool,
    pub(super) has_session_params: bool,
    pub(super) tx_lost: bool,
    /// Every session setting applied, in order. A lost connection keeps them:
    /// the next pinned connection replays them.
    pub(super) settings: Vec<SessionSetting>,
    /// The pinned connection still carries settings `reset_session` forgot
    /// inside a transaction. It is discarded, not pooled, when it is released.
    pub(super) discard_on_release: bool,
}

impl PinnedSession {
    /// Discard a pinned connection left tainted (e.g. cancelled RPC or framing error).
    pub(super) fn purge_if_tainted(&mut self) {
        if self.conn.as_ref().is_some_and(|c| c.is_tainted()) {
            if let Some(c) = self.conn.take() {
                c.discard();
            }
            self.discard_on_release = false;
            if self.in_tx {
                self.tx_lost = true;
            }
            self.in_tx = false;
        }
    }

    /// Discard the pinned connection and reset session tracking on auth, connection, or taint errors.
    /// The session settings stay: the next pinned connection replays them.
    pub(super) fn discard_if_fatal(&mut self, e: &NodeDbError) {
        let tainted = self.conn.as_ref().is_some_and(|c| c.is_tainted());
        if tainted || e.code() == ErrorCode::AUTH_EXPIRED || is_connection_error(e) {
            if let Some(c) = self.conn.take() {
                c.discard();
            }
            self.discard_on_release = false;
            if self.in_tx {
                self.tx_lost = true;
            }
            self.in_tx = false;
        }
    }

    /// Update pinning state after a transaction-terminating `commit` or `rollback`.
    pub(super) fn finish_tx(&mut self, res: NodeDbResult<()>) -> NodeDbResult<()> {
        self.in_tx = false;
        match res {
            Ok(()) => {
                if !self.has_session_params {
                    match self.conn.take() {
                        Some(c) if self.discard_on_release => c.discard(),
                        _ => {}
                    }
                    self.discard_on_release = false;
                }
                Ok(())
            }
            Err(e) => {
                // The transaction state of the connection is unknown: never
                // hand it to another caller. A session setting replays on the
                // next pinned connection.
                if let Some(c) = self.conn.take() {
                    c.discard();
                }
                self.discard_on_release = false;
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
        is_request_auth: bool,
    ) -> NodeDbResult<PooledConnection<'a>> {
        if err.code() == ErrorCode::AUTH_EXPIRED {
            if is_request_auth {
                return Err(err);
            }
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
    /// `BEGIN`, `COMMIT`, `ROLLBACK`, `SET`, `RESET` and `USE DATABASE` pin the session as
    /// [`Self::begin`] and [`Self::set_parameter`] do.
    pub async fn query(&self, sql: &str) -> NodeDbResult<QueryResult> {
        if let Some(kind) = SessionStatement::classify(sql)? {
            return self.session_sql(sql, kind, SessionExec::Sql(&[])).await;
        }
        with_pooled_conn!(self, |conn| conn.execute_sql(sql).await)
    }

    /// Execute a DDL command.
    pub async fn ddl(&self, sql: &str) -> NodeDbResult<QueryResult> {
        if let Some(kind) = SessionStatement::classify(sql)? {
            return self.session_sql(sql, kind, SessionExec::Ddl).await;
        }
        with_pooled_conn!(self, |conn| conn.execute_ddl(sql).await)
    }

    /// The pinned connection, pinning a fresh one when none is pinned. A fresh
    /// connection replays every session setting first.
    pub(super) async fn pinned_conn<'p>(
        &self,
        pinned: &'p mut PinnedSession,
    ) -> NodeDbResult<&'p mut OwnedPooledConnection> {
        if pinned.conn.is_none() {
            let mut conn = self.pool.acquire_owned().await?;
            for setting in &pinned.settings {
                let replayed = match setting {
                    SessionSetting::Param(key, value) => conn.set_parameter(key, value).await,
                    SessionSetting::Sql(sql) => conn.execute_sql(sql).await.map(|_| ()),
                };
                if let Err(e) = replayed {
                    conn.discard();
                    return Err(e);
                }
            }
            pinned.conn = Some(conn);
        }
        Ok(pinned.conn.as_mut().expect("pinned above"))
    }

    /// Run a `BEGIN`, `COMMIT`, `ROLLBACK`, `SET` or `RESET` sent as SQL text
    /// on the pinned connection, and track what it does to the session.
    pub(super) async fn session_sql(
        &self,
        sql: &str,
        kind: SessionStatement,
        exec: SessionExec<'_>,
    ) -> NodeDbResult<QueryResult> {
        let mut pinned = self.pinned.lock().await;
        pinned.purge_if_tainted();
        match kind {
            SessionStatement::Begin | SessionStatement::Rollback => pinned.tx_lost = false,
            SessionStatement::Chain if pinned.tx_lost => {
                pinned.tx_lost = false;
                return Err(NodeDbError::sync_connection_failed(
                    "pinned transaction connection was lost",
                ));
            }
            SessionStatement::Commit if pinned.tx_lost => {
                pinned.tx_lost = false;
                return Err(NodeDbError::sync_connection_failed(
                    "pinned transaction connection was lost",
                ));
            }
            SessionStatement::Setting | SessionStatement::ResetAll if pinned.tx_lost => {
                return Err(NodeDbError::sync_connection_failed(
                    "pinned transaction connection was lost",
                ));
            }
            _ => {}
        }
        let conn = self.pinned_conn(&mut pinned).await?;
        let res = match exec {
            SessionExec::Ddl => conn.execute_ddl(sql).await,
            SessionExec::Sql([]) => conn.execute_sql(sql).await,
            SessionExec::Sql(params) => conn.execute_sql_with_params(sql, params).await,
        };
        match kind {
            SessionStatement::Chain => match res {
                // The next transaction runs on this connection.
                Ok(r) => {
                    pinned.in_tx = true;
                    Ok(r)
                }
                Err(e) => Err(pinned
                    .finish_tx(Err(e))
                    .expect_err("an error stays an error")),
            },
            SessionStatement::Commit | SessionStatement::Rollback => match res {
                Ok(r) => pinned.finish_tx(Ok(())).map(|()| r),
                Err(e) => Err(pinned
                    .finish_tx(Err(e))
                    .expect_err("an error stays an error")),
            },
            SessionStatement::ResetAll => {
                match &res {
                    // The server forgot every setting: the connection is clean.
                    Ok(_) => {
                        pinned.settings.clear();
                        pinned.has_session_params = false;
                    }
                    Err(e) => pinned.discard_if_fatal(e),
                }
                if !pinned.in_tx && !pinned.has_session_params {
                    pinned.conn = None;
                }
                res
            }
            SessionStatement::Begin | SessionStatement::Setting => {
                match &res {
                    Ok(_) if kind == SessionStatement::Begin => pinned.in_tx = true,
                    Ok(_) => {
                        pinned.settings.push(SessionSetting::Sql(sql.to_string()));
                        pinned.has_session_params = true;
                    }
                    Err(e) => pinned.discard_if_fatal(e),
                }
                if !pinned.in_tx && !pinned.has_session_params {
                    pinned.conn = None;
                }
                res
            }
        }
    }

    /// Forget every session setting and release the pinned connection. The
    /// connection carries the settings, so it is discarded, not pooled. Inside
    /// a transaction the connection stays pinned until it ends.
    pub async fn reset_session(&self) {
        let mut pinned = self.pinned.lock().await;
        let carried = pinned.has_session_params;
        pinned.settings.clear();
        pinned.has_session_params = false;
        if pinned.in_tx {
            pinned.discard_on_release |= carried;
        } else if let Some(c) = pinned.conn.take() {
            c.discard();
        }
    }

    /// Begin a transaction on the pinned session connection.
    pub async fn begin(&self) -> NodeDbResult<()> {
        let mut pinned = self.pinned.lock().await;
        pinned.purge_if_tainted();
        pinned.tx_lost = false;
        let res = self.pinned_conn(&mut pinned).await?.begin().await;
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
        let res = self
            .pinned_conn(&mut pinned)
            .await?
            .set_parameter(key, value)
            .await;
        match res {
            Ok(()) => {
                pinned
                    .settings
                    .push(SessionSetting::Param(key.to_string(), value.to_string()));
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

macro_rules! __with_pooled_conn_request_auth {
    ($client:expr, $is_request_auth:expr, |$conn:ident| $body:expr) => {{
        let mut pinned_guard = $client.pinned.lock().await;
        pinned_guard.purge_if_tainted();
        if pinned_guard.tx_lost {
            Err(::nodedb_types::error::NodeDbError::sync_connection_failed(
                "pinned transaction connection was lost",
            ))
        } else if pinned_guard.conn.is_some() || pinned_guard.has_session_params {
            // A session with settings runs on its pinned connection, which a
            // fresh pin builds by replaying them.
            match $client.pinned_conn(&mut pinned_guard).await {
                Err(e) => Err(e),
                Ok($conn) => match { $body } {
                    Ok(res) => Ok(res),
                    Err(e) => {
                        pinned_guard.discard_if_fatal(&e);
                        Err(e)
                    }
                },
            }
        } else {
            drop(pinned_guard);
            match $client.pool.acquire().await {
                Err(e) => Err(e),
                Ok(mut $conn) => {
                    let mut auth_retries = 0usize;
                    let mut conn_retried = false;
                    let is_request_auth: bool = $is_request_auth;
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
                                        is_request_auth,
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
    }};
}
pub(super) use __with_pooled_conn_request_auth as with_pooled_conn_request_auth;

macro_rules! __with_pooled_conn {
    ($client:expr, |$conn:ident| $body:expr) => {
        $crate::native::client::core::with_pooled_conn_request_auth!($client, false, |$conn| $body)
    };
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

#[cfg(test)]
#[path = "core_session_text_tests.rs"]
mod session_text_tests;
