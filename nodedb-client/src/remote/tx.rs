// SPDX-License-Identifier: Apache-2.0

//! Pinned transaction handle (`RemoteTx`) for `NodeDbRemote`.
//!
//! `NodeDbRemote` shares a single multiplexed `tokio_postgres::Client` behind
//! an `Arc<Mutex<Client>>`. `RemoteTx` holds an `OwnedMutexGuard<Client>` for
//! the lifetime of the transaction so concurrent tasks cannot interleave
//! statements inside the open block. Dropping an unfinished `RemoteTx` spawns
//! a `ROLLBACK` task that holds the guard until rollback completes.

use async_trait::async_trait;
use tokio::sync::OwnedMutexGuard;
use tokio_postgres::Client;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::traits::core::NodeDbTransaction;

use super::client::sql_lifecycle::{execute_sql_on_client, pg_error_to_nodedb};

/// A pinned pgwire transaction bound to the client's connection mutex.
pub struct RemoteTx {
    client: Option<OwnedMutexGuard<Client>>,
    finished: bool,
}

impl RemoteTx {
    pub(crate) fn new(client: OwnedMutexGuard<Client>) -> Self {
        Self {
            client: Some(client),
            finished: false,
        }
    }
}

#[async_trait]
impl NodeDbTransaction for RemoteTx {
    async fn execute_sql(&mut self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| NodeDbError::internal("remote transaction already finished"))?;
        execute_sql_on_client(client, query, params).await
    }

    async fn commit(mut self: Box<Self>) -> NodeDbResult<()> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| NodeDbError::internal("remote transaction already finished"))?;
        let res = client
            .simple_query("COMMIT")
            .await
            .map_err(|e| pg_error_to_nodedb("commit", &e));
        self.finished = true;
        res?;
        Ok(())
    }

    async fn rollback(mut self: Box<Self>) -> NodeDbResult<()> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| NodeDbError::internal("remote transaction already finished"))?;
        let res = client
            .simple_query("ROLLBACK")
            .await
            .map_err(|e| pg_error_to_nodedb("rollback", &e));
        self.finished = true;
        res?;
        Ok(())
    }
}

impl Drop for RemoteTx {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Some(guard) = self.client.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                let _ = guard.simple_query("ROLLBACK").await;
            });
        }
    }
}
