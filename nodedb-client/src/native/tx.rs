// SPDX-License-Identifier: Apache-2.0

//! Pinned transaction handle (`NativeTx`) for `NativeClient`.
//!
//! A `NativeTx<'a>` borrows a single `PooledConnection<'a>` for the entire
//! lifetime of the transaction. All statements, `commit`, and `rollback`
//! execute on that exact socket without ever calling `recover_pooled_conn` or
//! re-acquiring from the pool. If the `NativeTx` is dropped without a
//! successful `commit` or `rollback`, the underlying socket is discarded
//! (never returned to the pool).

use async_trait::async_trait;

use nodedb_types::error::{ErrorCode, NodeDbError, NodeDbResult};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::traits::core::NodeDbTransaction;

use super::client::NativeClient;
use super::client::core::is_connection_error;
use super::pool::PooledConnection;

/// A pinned native-protocol transaction bound to a single pooled socket.
pub struct NativeTx<'a> {
    conn: Option<PooledConnection<'a>>,
    request_auth: Option<String>,
    finished: bool,
}

impl<'a> NativeTx<'a> {
    pub(crate) fn new(conn: PooledConnection<'a>, request_auth: Option<String>) -> Self {
        Self {
            conn: Some(conn),
            request_auth,
            finished: false,
        }
    }

    /// Returns `true` if the transaction has already committed, rolled back, or
    /// discarded its socket due to a transport/auth-expired error.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Execute a SQL statement with bound parameters on this pinned transaction
    /// socket, reusing the per-request auth token established at `BEGIN` (if any).
    pub async fn execute_sql(&mut self, sql: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        self.execute_sql_with_auth(sql, params, None).await
    }

    /// Execute a SQL statement with bound parameters and an optional
    /// per-request authentication token (`FID_REQUEST_AUTH = 99`) on this
    /// pinned transaction socket.
    ///
    /// When `request_auth` is `Some`, it is sent on this frame and retained as
    /// the token for subsequent statements and `commit`/`rollback`. When `None`,
    /// the token established at `BEGIN` (if any) is reused.
    ///
    /// Never retries on another socket. On transport or auth-expired error,
    /// discards the pinned socket and returns `Err`.
    pub async fn execute_sql_with_auth(
        &mut self,
        sql: &str,
        params: &[Value],
        request_auth: Option<&str>,
    ) -> NodeDbResult<QueryResult> {
        if let Some(tok) = request_auth {
            self.request_auth = Some(tok.to_owned());
        }
        let effective_auth = request_auth.or(self.request_auth.as_deref());
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| NodeDbError::internal("transaction connection already discarded"))?;
        match conn
            .execute_sql_with_params_and_auth(sql, params, effective_auth)
            .await
        {
            Ok(res) => Ok(res),
            Err(e) if is_connection_error(&e) || e.code() == ErrorCode::AUTH_EXPIRED => {
                self.finished = true;
                if let Some(c) = self.conn.take() {
                    c.discard();
                }
                Err(e)
            }
            Err(e) => Err(e),
        }
    }

    /// Commit the transaction on the pinned socket and return the clean
    /// connection to the pool.
    ///
    /// Keeps `self.conn` in place across the `.await` so dropping/cancelling
    /// the future unconditionally discards the socket via `Drop`.
    pub async fn commit(mut self) -> NodeDbResult<()> {
        let auth = self.request_auth.as_deref();
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| NodeDbError::internal("transaction connection already discarded"))?;
        match conn.commit_with_auth(auth).await {
            Ok(()) => {
                self.finished = true;
                Ok(())
            }
            Err(e) => {
                self.finished = true;
                // Keep the socket alive when the server cleanly aborted the
                // transaction (e.g. NDB-1001 write conflict) and framing is
                // intact; discarding healthy sockets under contention triggers
                // reconnect/SCRAM login storms (NDB-1023, #764).
                let reusable =
                    !conn.is_tainted() && (e.is_retryable_conflict() || e.is_client_error());
                if !reusable && let Some(c) = self.conn.take() {
                    c.discard();
                }
                Err(e)
            }
        }
    }

    /// Rollback the transaction on the pinned socket and return the clean
    /// connection to the pool.
    ///
    /// Keeps `self.conn` in place across the `.await` so dropping/cancelling
    /// the future unconditionally discards the socket via `Drop`.
    pub async fn rollback(mut self) -> NodeDbResult<()> {
        let auth = self.request_auth.as_deref();
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| NodeDbError::internal("transaction connection already discarded"))?;
        match conn.rollback_with_auth(auth).await {
            Ok(()) => {
                self.finished = true;
                Ok(())
            }
            Err(e) => {
                self.finished = true;
                if let Some(c) = self.conn.take() {
                    c.discard();
                }
                Err(e)
            }
        }
    }
}

impl Drop for NativeTx<'_> {
    fn drop(&mut self) {
        if !self.finished
            && let Some(conn) = self.conn.take()
        {
            conn.discard();
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl NodeDbTransaction for NativeTx<'_> {
    async fn execute_sql(&mut self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        NativeTx::execute_sql(self, query, params).await
    }

    async fn commit(self: Box<Self>) -> NodeDbResult<()> {
        NativeTx::commit(*self).await
    }

    async fn rollback(self: Box<Self>) -> NodeDbResult<()> {
        NativeTx::rollback(*self).await
    }
}

impl NativeClient {
    /// Begin a pinned transaction on a single pooled connection.
    pub async fn begin_tx(&self) -> NodeDbResult<NativeTx<'_>> {
        self.begin_tx_with_auth(None).await
    }

    /// Begin a pinned transaction on a single pooled connection with an
    /// optional per-request authentication token (`FID_REQUEST_AUTH = 99`).
    pub async fn begin_tx_with_auth(
        &self,
        request_auth: Option<&str>,
    ) -> NodeDbResult<NativeTx<'_>> {
        let mut conn = self.pool.acquire().await?;
        if let Err(e) = conn.begin_with_auth(request_auth).await {
            conn.discard();
            return Err(e);
        }
        Ok(NativeTx::new(conn, request_auth.map(str::to_owned)))
    }
}

#[cfg(test)]
#[path = "tx_tests.rs"]
mod tests;
