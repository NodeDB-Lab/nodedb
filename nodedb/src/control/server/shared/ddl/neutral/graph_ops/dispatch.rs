// SPDX-License-Identifier: BUSL-1.1

//! Dispatch a parsed graph-overlay statement to its protocol-neutral handler.

use nodedb_sql::ddl_ast::statement::{GraphStmt, NodedbStatement};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::{algo, edge, edge_delete, edge_insert, edge_unit, rag_fusion, stats, traverse};

/// Dispatch a parsed graph-overlay variant to its handler.
///
/// Returns `None` when the statement is not a graph-overlay variant this family
/// owns (e.g. `GraphStmt::MatchQuery`, which the router dispatches to the neutral
/// `match_ops` handler from its own typed arm before calling this), so the caller
/// falls through to the transitional pgwire delegation.
pub async fn dispatch_graph(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    stmt: NodedbStatement,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    // Graph reads honour the session's read consistency, like every other
    // read (see `DmlTxnCtx::linearizable_reads` for the default).
    let linearizable = txn_ctx.linearizable_reads();
    match stmt {
        NodedbStatement::Graph(GraphStmt::GraphInsertEdge { collection, edges }) => {
            if let Err(e) = edge_unit::admit_edge_write(
                state,
                identity,
                database_id,
                edge_unit::EdgeWriteKind::Insert,
                &collection,
                edges.len(),
            ) {
                return Some(Err(e));
            }
            let edges = match edge_insert::edge_inserts_from_specs(edges) {
                Ok(edges) => edges,
                Err(e) => return Some(Err(e)),
            };
            Some(
                edge_insert::insert_edges(state, identity, database_id, collection, edges, txn_ctx)
                    .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::GraphDeleteEdge { collection, edges }) => Some(
            edge_delete::delete_edges(
                state,
                identity,
                database_id,
                collection,
                edges.into_iter().map(Into::into).collect(),
                txn_ctx,
            )
            .await,
        ),
        NodedbStatement::Graph(GraphStmt::GraphSetLabels {
            node_id,
            labels,
            remove,
        }) => Some(
            edge::set_node_labels(
                state,
                identity,
                database_id,
                node_id,
                labels,
                remove,
                txn_ctx,
            )
            .await,
        ),
        NodedbStatement::Graph(GraphStmt::GraphTraverse {
            collection,
            start,
            depth,
            edge_labels,
            direction,
            edge_predicate,
            temporal,
        }) => {
            let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
                state, txn_ctx, temporal,
            )
            .await
            {
                Ok(temporal) => temporal,
                Err(e) => return Some(Err(DdlError::from_error(&e))),
            };
            // Every hop of the walk merges the session transaction's staged
            // edge writes. Idle sessions resolve to `None`.
            let (txn_id, _) = txn_ctx.sessions.txn_identity(txn_ctx.session_id);
            Some(
                traverse::traverse(
                    state,
                    identity,
                    database_id,
                    traverse::TraverseRequest {
                        collection,
                        start,
                        depth,
                        edge_labels,
                        direction,
                        edge_predicate,
                        txn_id,
                        linearizable,
                        temporal,
                    },
                )
                .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::GraphNeighbors {
            collection,
            node,
            edge_labels,
            direction,
            temporal,
        }) => {
            let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
                state, txn_ctx, temporal,
            )
            .await
            {
                Ok(temporal) => temporal,
                Err(e) => return Some(Err(DdlError::from_error(&e))),
            };
            // Read-your-own-writes for single-hop GRAPH reads needs the
            // session's active `TxnId` so the Data Plane merges this
            // transaction's staged edge writes (`GraphTxnOverlay`). Idle
            // sessions resolve to `None` (autocommit read).
            let (txn_id, _) = txn_ctx.sessions.txn_identity(txn_ctx.session_id);
            Some(
                traverse::neighbors(
                    state,
                    identity,
                    database_id,
                    traverse::NeighborsRequest {
                        collection,
                        node,
                        edge_labels,
                        direction,
                        txn_id,
                        linearizable,
                        temporal,
                    },
                )
                .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::GraphPath {
            collection,
            src,
            dst,
            max_depth,
            edge_labels,
            edge_predicate,
            temporal,
        }) => {
            let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
                state, txn_ctx, temporal,
            )
            .await
            {
                Ok(temporal) => temporal,
                Err(e) => return Some(Err(DdlError::from_error(&e))),
            };
            // Every hop of the path search merges the session transaction's
            // staged edge writes. Idle sessions resolve to `None`.
            let (txn_id, _) = txn_ctx.sessions.txn_identity(txn_ctx.session_id);
            Some(
                traverse::shortest_path(
                    state,
                    identity,
                    database_id,
                    traverse::ShortestPathRequest {
                        collection,
                        src,
                        dst,
                        max_depth,
                        edge_labels,
                        edge_predicate,
                        txn_id,
                        linearizable,
                        temporal,
                    },
                )
                .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::GraphAlgo {
            algorithm,
            collection,
            edge_label,
            damping,
            tolerance,
            resolution,
            max_iterations,
            sample_size,
            source_node,
            direction,
            mode,
            personalization,
            temporal,
        }) => {
            let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
                state, txn_ctx, temporal,
            )
            .await
            {
                Ok(temporal) => temporal,
                Err(e) => return Some(Err(DdlError::from_error(&e))),
            };
            Some(
                algo::algo(
                    state,
                    identity,
                    database_id,
                    algo::AlgoRequest {
                        algorithm_name: &algorithm,
                        collection,
                        edge_label,
                        damping,
                        tolerance,
                        resolution,
                        max_iterations,
                        sample_size,
                        source_node,
                        direction,
                        mode,
                        personalization,
                        linearizable,
                        temporal,
                    },
                )
                .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::GraphRagFusion {
            collection,
            params,
            temporal,
        }) => {
            let temporal = match crate::control::server::graph_dispatch::block_graph_temporal(
                state, txn_ctx, temporal,
            )
            .await
            {
                Ok(temporal) => temporal,
                Err(e) => return Some(Err(DdlError::from_error(&e))),
            };
            Some(
                rag_fusion::rag_fusion(
                    state,
                    identity,
                    database_id,
                    rag_fusion::RagFusionRequest {
                        collection,
                        params,
                        linearizable,
                        temporal,
                        txn_ctx,
                    },
                )
                .await,
            )
        }
        NodedbStatement::Graph(GraphStmt::ShowGraphStats {
            collection,
            verbose,
            as_of,
        }) => Some(
            stats::show_graph_stats(
                state,
                identity,
                database_id,
                collection,
                verbose,
                as_of,
                linearizable,
            )
            .await,
        ),
        // `MatchQuery` (handled by the router's typed arm → neutral `match_ops`)
        // and every non-graph-overlay variant return None so the caller can route
        // them elsewhere.
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_sql::ddl_ast::{GraphEdgeId, GraphEdgeSpec, GraphProperties};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::server::shared::session::DetachedTxnScope;
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("dispatch-authz.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (dir, state)
    }

    fn readonly_identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            10,
            "reader",
            TenantId::new(1),
            AuthMethod::Trust,
            vec![Role::ReadOnly],
            None,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        )
    }

    #[tokio::test]
    async fn insert_edge_authorizes_before_parsing_properties() {
        let (_dir, state) = test_state();
        let identity = readonly_identity();
        let txn_scope = DetachedTxnScope::new();
        let txn_ctx = txn_scope.ctx();

        for properties in [
            GraphProperties::Object("{ invalid: ".to_owned()),
            GraphProperties::Quoted("{not-json".to_owned()),
        ] {
            let stmt = NodedbStatement::Graph(GraphStmt::GraphInsertEdge {
                collection: "g".to_owned(),
                edges: vec![GraphEdgeSpec {
                    src: "a".to_owned(),
                    dst: "b".to_owned(),
                    label: "KNOWS".to_owned(),
                    id: GraphEdgeId::Default,
                    weight: None,
                    properties,
                    valid_from_ms: None,
                    valid_until_ms: None,
                }],
            });
            let err = dispatch_graph(&state, &identity, DatabaseId::DEFAULT, stmt, &txn_ctx)
                .await
                .expect("GraphInsertEdge must be handled")
                .expect_err("readonly caller must be refused before PROPERTIES parsing");
            assert_eq!(err.sqlstate, "42501", "got error: {}", err.message);
        }
    }
}
