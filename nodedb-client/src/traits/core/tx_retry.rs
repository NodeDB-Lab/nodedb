// SPDX-License-Identifier: Apache-2.0

//! Conflict-retry helper for [`super::trait_def::NodeDb::begin`] transactions.

use std::future::Future;
use std::pin::Pin;

use nodedb_types::error::NodeDbResult;

use super::trait_def::NodeDb;
use super::tx_def::NodeDbTransaction;

/// Configuration for [`retry_tx`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryConfig {
    /// Maximum number of attempts (`0` is clamped to `1`).
    pub max_attempts: usize,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self { max_attempts: 4 }
    }
}

/// Boxed future returned by a [`retry_tx`] closure on native targets.
#[cfg(not(target_arch = "wasm32"))]
pub type TxFuture<'a, T> = Pin<Box<dyn Future<Output = NodeDbResult<T>> + Send + 'a>>;

/// Boxed future returned by a [`retry_tx`] closure on `wasm32`.
#[cfg(target_arch = "wasm32")]
pub type TxFuture<'a, T> = Pin<Box<dyn Future<Output = NodeDbResult<T>> + 'a>>;

/// Run `op` inside a transaction, committing on `Ok` and retrying only on
/// retryable serialization conflicts ([`nodedb_types::NodeDbError::is_retryable_conflict`]).
///
/// If `op` returns `Err`, the transaction is dropped (rolling back
/// automatically) before deciding whether to retry.
pub async fn retry_tx<D, T, F>(db: &D, config: &RetryConfig, mut op: F) -> NodeDbResult<T>
where
    D: NodeDb + ?Sized,
    F: for<'a> FnMut(&'a mut (dyn NodeDbTransaction + 'a)) -> TxFuture<'a, T>,
{
    let max_attempts = config.max_attempts.max(1);
    let mut attempt = 0;
    loop {
        let mut tx = db.begin().await?;
        let outcome = op(tx.as_mut()).await;
        match outcome {
            Ok(value) => match tx.commit().await {
                Ok(()) => return Ok(value),
                Err(err) if err.is_retryable_conflict() && attempt + 1 < max_attempts => {
                    attempt += 1;
                }
                Err(err) => return Err(err),
            },
            Err(err) => {
                drop(tx);
                if err.is_retryable_conflict() && attempt + 1 < max_attempts {
                    attempt += 1;
                } else {
                    return Err(err);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use async_trait::async_trait;
    use nodedb_types::document::Document;
    use nodedb_types::error::{NodeDbError, NodeDbResult};
    use nodedb_types::filter::{EdgeFilter, MetadataFilter};
    use nodedb_types::graph::{Direction, GraphStats};
    use nodedb_types::id::{EdgeId, NodeId};
    use nodedb_types::protocol::EdgeWrite;
    use nodedb_types::result::{QueryResult, SearchResult, SubGraph};
    use nodedb_types::text_search::TextSearchParams;
    use nodedb_types::value::Value;

    use super::*;
    use crate::traits::core::NodeDbGraph;

    struct StubTx {
        fail_commit: bool,
        dropped_without_finish: Arc<AtomicBool>,
        finished: bool,
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
    impl NodeDbTransaction for StubTx {
        async fn execute_sql(
            &mut self,
            _query: &str,
            _params: &[Value],
        ) -> NodeDbResult<QueryResult> {
            Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
                rows_affected: 0,
                command: None,
            })
        }

        async fn commit(mut self: Box<Self>) -> NodeDbResult<()> {
            self.finished = true;
            if self.fail_commit {
                Err(NodeDbError::transaction_rollback("40001 conflict"))
            } else {
                Ok(())
            }
        }

        async fn rollback(mut self: Box<Self>) -> NodeDbResult<()> {
            self.finished = true;
            Ok(())
        }
    }

    impl Drop for StubTx {
        fn drop(&mut self) {
            if !self.finished {
                self.dropped_without_finish.store(true, Ordering::SeqCst);
            }
        }
    }

    struct StubDb {
        begins: AtomicUsize,
        fail_commits: usize,
        dropped: Arc<AtomicBool>,
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
    impl NodeDbGraph for StubDb {
        async fn graph_traverse(
            &self,
            _collection: &str,
            _start: &NodeId,
            _depth: u8,
            _direction: Direction,
            _edge_filter: Option<&EdgeFilter>,
        ) -> NodeDbResult<SubGraph> {
            Err(NodeDbError::storage("unused"))
        }
        async fn graph_insert_edge(
            &self,
            _collection: &str,
            _from: &NodeId,
            _to: &NodeId,
            _edge_type: &str,
            _properties: Option<Document>,
        ) -> NodeDbResult<EdgeId> {
            Err(NodeDbError::storage("unused"))
        }
        async fn graph_delete_edge(
            &self,
            _collection: &str,
            _edge_id: &EdgeId,
        ) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn graph_stats(
            &self,
            _collection: Option<&str>,
            _as_of: Option<i64>,
        ) -> NodeDbResult<Vec<GraphStats>> {
            Err(NodeDbError::storage("unused"))
        }
        async fn graph_insert_edges(
            &self,
            _collection: &str,
            _edges: &[EdgeWrite],
        ) -> NodeDbResult<u64> {
            Err(NodeDbError::storage("unused"))
        }
        async fn graph_delete_edges(
            &self,
            _collection: &str,
            _edges: &[EdgeId],
        ) -> NodeDbResult<u64> {
            Err(NodeDbError::storage("unused"))
        }
    }

    #[cfg_attr(not(target_arch = "wasm32"), async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
    impl NodeDb for StubDb {
        async fn vector_search(
            &self,
            _c: &str,
            _q: &[f32],
            _k: usize,
            _f: Option<&MetadataFilter>,
            _a: Option<&HashSet<String>>,
        ) -> NodeDbResult<Vec<SearchResult>> {
            Err(NodeDbError::storage("unused"))
        }
        async fn vector_insert(
            &self,
            _c: &str,
            _id: &str,
            _e: &[f32],
            _m: Option<Document>,
        ) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn vector_delete(&self, _c: &str, _id: &str) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn document_get(&self, _c: &str, _id: &str) -> NodeDbResult<Option<Document>> {
            Err(NodeDbError::storage("unused"))
        }
        async fn document_put(&self, _c: &str, _d: Document) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn document_delete(&self, _c: &str, _id: &str) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn list_insert(
            &self,
            _c: &str,
            _id: &str,
            _p: &str,
            _i: usize,
            _f: &Value,
        ) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn list_delete(&self, _c: &str, _id: &str, _p: &str, _i: usize) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn list_move(
            &self,
            _c: &str,
            _id: &str,
            _p: &str,
            _f: usize,
            _t: usize,
        ) -> NodeDbResult<()> {
            Err(NodeDbError::storage("unused"))
        }
        async fn text_search(
            &self,
            _c: &str,
            _f: &str,
            _q: &str,
            _k: usize,
            _p: TextSearchParams,
            _a: Option<&HashSet<String>>,
        ) -> NodeDbResult<Vec<SearchResult>> {
            Err(NodeDbError::storage("unused"))
        }
        async fn execute_sql(&self, _q: &str, _p: &[Value]) -> NodeDbResult<QueryResult> {
            Err(NodeDbError::storage("unused"))
        }
        async fn begin<'a>(&'a self) -> NodeDbResult<Box<dyn NodeDbTransaction + 'a>> {
            let n = self.begins.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(StubTx {
                fail_commit: n < self.fail_commits,
                dropped_without_finish: Arc::clone(&self.dropped),
                finished: false,
            }))
        }
    }

    #[tokio::test]
    async fn retry_tx_retries_on_conflict_then_succeeds() {
        let db = StubDb {
            begins: AtomicUsize::new(0),
            fail_commits: 2,
            dropped: Arc::new(AtomicBool::new(false)),
        };
        let out = retry_tx(&db, &RetryConfig { max_attempts: 4 }, |tx| {
            Box::pin(async move {
                let _ = tx.execute_sql("SELECT 1", &[]).await?;
                Ok(42)
            })
        })
        .await
        .expect("must succeed on 3rd attempt");
        assert_eq!(out, 42);
        assert_eq!(db.begins.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn retry_tx_does_not_retry_non_conflict_errors_and_drops_tx() {
        let dropped = Arc::new(AtomicBool::new(false));
        let db = StubDb {
            begins: AtomicUsize::new(0),
            fail_commits: 0,
            dropped: Arc::clone(&dropped),
        };
        let err = retry_tx(&db, &RetryConfig { max_attempts: 4 }, |_tx| {
            Box::pin(async move { Err::<(), _>(NodeDbError::bad_request("invalid")) })
        })
        .await
        .expect_err("non-conflict error must abort immediately");
        assert!(!err.is_retryable_conflict());
        assert_eq!(db.begins.load(Ordering::SeqCst), 1);
        assert!(dropped.load(Ordering::SeqCst));
    }
}
