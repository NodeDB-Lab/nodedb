// SPDX-License-Identifier: Apache-2.0

//! Graph operation implementations for `NativeClient`.

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::filter::EdgeFilter;
use nodedb_types::graph::GraphStats;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::{
    EdgeDeleteBatch, EdgeKey, EdgePutBatch, EdgeWrite, OpCode, TextFields,
};
use nodedb_types::result::SubGraph;

use super::core::{NativeClient, with_pooled_conn_request_auth};
use crate::native::connection::check_error;
use crate::sql_escape::quote_string_literal;

impl NativeClient {
    /// Traverse a graph with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_traverse_with_request_auth(
        &self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: nodedb_types::graph::Direction,
        edge_filter: Option<&EdgeFilter>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<SubGraph> {
        let sql = crate::graph_dsl::build_graph_traverse_sql(
            collection,
            start,
            depth,
            direction,
            edge_filter,
        )?;
        let result = self
            .execute_sql_with_request_auth(&sql, &[], request_auth)
            .await?;
        crate::graph_dsl::decode_traverse_result(&result.columns, &result.rows)
    }

    pub(super) async fn graph_traverse_impl(
        &self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: nodedb_types::graph::Direction,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        self.graph_traverse_with_request_auth(
            collection,
            start,
            depth,
            direction,
            edge_filter,
            None,
        )
        .await
    }

    /// Find the shortest path between two nodes with an optional per-request actor JWT.
    pub async fn graph_shortest_path_with_request_auth(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        max_depth: u8,
        edge_filter: Option<&EdgeFilter>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        let sql =
            crate::graph_dsl::build_graph_path_sql(collection, from, to, max_depth, edge_filter)?;
        let result = self
            .execute_sql_with_request_auth(&sql, &[], request_auth)
            .await?;
        crate::graph_dsl::decode_path_result(&result.columns, &result.rows)
    }

    pub(super) async fn graph_shortest_path_impl(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        max_depth: u8,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        self.graph_shortest_path_with_request_auth(
            collection,
            from,
            to,
            max_depth,
            edge_filter,
            None,
        )
        .await
    }

    /// Insert an edge with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_insert_edge_with_request_auth(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        properties: Option<Document>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<EdgeId> {
        let properties = properties.map(|d| nodedb_types::Value::Object(d.fields));
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::EdgePut,
                    TextFields {
                        collection: Some(collection.to_string()),
                        from_node: Some(from.as_str().to_string()),
                        to_node: Some(to.as_str().to_string()),
                        edge_type: Some(edge_type.to_string()),
                        properties: properties.clone(),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => check_error(&resp),
                Err(e) => Err(e),
            }
        })?;
        EdgeId::try_first(from.clone(), to.clone(), edge_type)
            .map_err(|e| NodeDbError::storage(format!("invalid edge label: {e}")))
    }

    pub(super) async fn graph_insert_edge_impl(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        self.graph_insert_edge_with_request_auth(collection, from, to, edge_type, properties, None)
            .await
    }

    /// Delete an edge with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_delete_edge_with_request_auth(
        &self,
        collection: &str,
        edge_id: &EdgeId,
        request_auth: Option<&str>,
    ) -> NodeDbResult<()> {
        if edge_id.seq != 0 {
            return Err(NodeDbError::bad_request(format!(
                "graph_delete_edge: EdgeId seq must be 0, got {}",
                edge_id.seq
            )));
        }
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    OpCode::EdgeDelete,
                    TextFields {
                        collection: Some(collection.to_string()),
                        from_node: Some(edge_id.src.as_str().to_string()),
                        to_node: Some(edge_id.dst.as_str().to_string()),
                        edge_type: Some(edge_id.label.clone()),
                        edge_id: (!edge_id.edge_id.is_empty()).then(|| edge_id.edge_id.clone()),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => check_error(&resp),
                Err(e) => Err(e),
            }
        })
    }

    pub(super) async fn graph_delete_edge_impl(
        &self,
        collection: &str,
        edge_id: &EdgeId,
    ) -> NodeDbResult<()> {
        self.graph_delete_edge_with_request_auth(collection, edge_id, None)
            .await
    }

    /// Batch insert edges with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_insert_edges_with_request_auth(
        &self,
        collection: &str,
        edges: &[EdgeWrite],
        request_auth: Option<&str>,
    ) -> NodeDbResult<u64> {
        if edges.is_empty() {
            return Ok(0);
        }
        let payload = zerompk::to_msgpack_vec(&EdgePutBatch {
            edges: edges.to_vec(),
        })
        .map_err(|e| NodeDbError::serialization("msgpack", format!("EdgePutBatch: {e}")))?;
        self.send_edge_batch(OpCode::EdgePutBatch, collection, payload, request_auth)
            .await
    }

    /// One `EdgePutBatch` request. An empty slice writes nothing and sends
    /// nothing.
    pub(super) async fn graph_insert_edges_impl(
        &self,
        collection: &str,
        edges: &[EdgeWrite],
    ) -> NodeDbResult<u64> {
        self.graph_insert_edges_with_request_auth(collection, edges, None)
            .await
    }

    /// Batch delete edges with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_delete_edges_with_request_auth(
        &self,
        collection: &str,
        edges: &[EdgeId],
        request_auth: Option<&str>,
    ) -> NodeDbResult<u64> {
        if edges.is_empty() {
            return Ok(0);
        }
        let keys: Vec<EdgeKey> = edges
            .iter()
            .map(|id| {
                if id.seq != 0 {
                    return Err(NodeDbError::bad_request(format!(
                        "graph_delete_edges: EdgeId seq must be 0, got {}",
                        id.seq
                    )));
                }
                Ok(EdgeKey {
                    src: id.src.clone(),
                    dst: id.dst.clone(),
                    label: id.label.clone(),
                    edge_id: id.edge_id.clone(),
                })
            })
            .collect::<NodeDbResult<_>>()?;
        let payload = zerompk::to_msgpack_vec(&EdgeDeleteBatch { edges: keys })
            .map_err(|e| NodeDbError::serialization("msgpack", format!("EdgeDeleteBatch: {e}")))?;
        self.send_edge_batch(OpCode::EdgeDeleteBatch, collection, payload, request_auth)
            .await
    }

    /// One `EdgeDeleteBatch` request. An empty slice deletes nothing and
    /// sends nothing.
    pub(super) async fn graph_delete_edges_impl(
        &self,
        collection: &str,
        edges: &[EdgeId],
    ) -> NodeDbResult<u64> {
        self.graph_delete_edges_with_request_auth(collection, edges, None)
            .await
    }

    /// Send one edge-batch request and read back its edge count.
    async fn send_edge_batch(
        &self,
        op: OpCode,
        collection: &str,
        payload: Vec<u8>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<u64> {
        with_pooled_conn_request_auth!(self, request_auth.is_some(), |conn| {
            match conn
                .send(
                    op,
                    TextFields {
                        collection: Some(collection.to_string()),
                        payload: Some(payload.clone()),
                        request_auth: request_auth.map(str::to_string),
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(resp) => {
                    check_error(&resp)?;
                    resp.rows_affected.ok_or_else(|| {
                        NodeDbError::internal(format!(
                            "{op:?}: the server answered with no edge count"
                        ))
                    })
                }
                Err(e) => Err(e),
            }
        })
    }

    /// Show graph stats with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_stats_with_request_auth(
        &self,
        collection: Option<&str>,
        as_of: Option<i64>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        let sql = build_native_graph_stats_sql(collection, as_of);
        let result = self
            .execute_sql_with_request_auth(&sql, &[], request_auth)
            .await?;
        parse_native_graph_stats(&result.columns, &result.rows)
    }

    pub(super) async fn graph_stats_impl(
        &self,
        collection: Option<&str>,
        as_of: Option<i64>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        self.graph_stats_with_request_auth(collection, as_of, None)
            .await
    }

    /// Run PageRank with an optional per-request actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn graph_pagerank_with_request_auth(
        &self,
        collection: &str,
        personalization: Option<&std::collections::HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
        request_auth: Option<&str>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        let sql = crate::graph_dsl::build_pagerank_sql(
            collection,
            personalization,
            damping,
            max_iterations,
        )?;
        let result = self
            .execute_sql_with_request_auth(&sql, &[], request_auth)
            .await?;
        crate::graph_dsl::parse_pagerank_rows(&result.columns, &result.rows)
    }

    pub(super) async fn graph_pagerank_impl(
        &self,
        collection: &str,
        personalization: Option<&std::collections::HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        self.graph_pagerank_with_request_auth(
            collection,
            personalization,
            damping,
            max_iterations,
            None,
        )
        .await
    }
}

/// Build the SQL for `SHOW GRAPH STATS` for the native protocol. Collection
/// and `as_of` are both optional; when absent the corresponding clause is
/// omitted entirely.
pub(crate) fn build_native_graph_stats_sql(collection: Option<&str>, as_of: Option<i64>) -> String {
    let mut sql = "SHOW GRAPH STATS".to_string();
    if let Some(c) = collection {
        sql.push(' ');
        sql.push_str(&quote_string_literal(c));
    }
    if let Some(ms) = as_of {
        sql.push_str(&format!(" AS OF SYSTEM TIME {ms}"));
    }
    sql
}

/// Parse a multi-row response from `SHOW GRAPH STATS` into a vec of
/// `GraphStats`. Empty rows produce an empty vec. Column-shape mismatches
/// are surfaced as errors — no silent fallbacks.
pub(crate) fn parse_native_graph_stats(
    columns: &[String],
    rows: &[Vec<nodedb_types::value::Value>],
) -> NodeDbResult<Vec<GraphStats>> {
    GraphStats::parse_show_stats_response(columns, rows)
}

#[cfg(test)]
#[path = "graph_tests.rs"]
mod tests;
