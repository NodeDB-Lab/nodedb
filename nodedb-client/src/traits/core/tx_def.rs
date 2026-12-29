// SPDX-License-Identifier: Apache-2.0

//! Object-safe transaction handle shared across `NativeClient`, `NodeDbRemote`,
//! and `NodeDbLite`.

use async_trait::async_trait;

use nodedb_types::error::NodeDbResult;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use super::marker::NodeDbTxMarker;

/// An open database transaction returned by [`super::trait_def::NodeDb::begin`].
///
/// Dropping an unfinished `Box<dyn NodeDbTransaction>` rolls back (or discards
/// the pinned server socket) automatically so no transaction leaks open.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait NodeDbTransaction: NodeDbTxMarker {
    /// Execute a SQL statement with bound parameters inside this transaction.
    async fn execute_sql(&mut self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult>;

    /// Commit this transaction atomically.
    async fn commit(self: Box<Self>) -> NodeDbResult<()>;

    /// Roll back this transaction, discarding all staged writes.
    async fn rollback(self: Box<Self>) -> NodeDbResult<()>;
}
