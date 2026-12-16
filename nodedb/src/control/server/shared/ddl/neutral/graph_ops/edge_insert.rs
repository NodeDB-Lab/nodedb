// SPDX-License-Identifier: BUSL-1.1

//! `GRAPH INSERT EDGE` and the native `EdgePutBatch`: one or more edges into
//! one collection, written as one unit (see `edge_unit`).
//!
//! The collection's write policy decides every edge on its own `PROPERTIES`
//! image, exactly as for a single edge. One refused edge refuses the whole
//! write before anything is written.

use nodedb_physical::physical_plan::GraphOp;
use nodedb_sql::ddl_ast::{GraphEdgeId, GraphEdgeSpec};
use nodedb_sql::valid_time::clause_interval;
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::{CollectionKey, QualifiedCollection, Surrogate};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, RecordHomes};

use super::super::super::result::{DdlError, DdlResult};
use super::edge_parse::{
    properties_and_weight_to_msgpack, validate_edge_id_clause, validate_edge_label,
    validate_node_id_clause,
};
use super::edge_unit::{
    EdgeWriteKind, PreparedEdge, admit_edge_write, bound_surrogate, endpoint_surrogates,
    in_transaction_block, stage_edges, write_edge_unit,
};
use super::support::ddl_err;

/// One edge to insert, its `PROPERTIES` already encoded as the native tagged
/// object the edge store holds. Empty bytes store no properties.
#[derive(Debug)]
pub struct EdgeInsert {
    pub src: String,
    pub dst: String,
    pub label: String,
    pub edge_id: String,
    pub properties: Vec<u8>,
    pub valid_from_ms: Option<i64>,
    pub valid_until_ms: Option<i64>,
}

/// The edges of a parsed `GRAPH INSERT EDGE`, their `ID` and `PROPERTIES` resolved.
pub fn edge_inserts_from_specs(specs: Vec<GraphEdgeSpec>) -> Result<Vec<EdgeInsert>, DdlError> {
    specs
        .into_iter()
        .map(|spec| {
            validate_node_id_clause("FROM", &spec.src)?;
            validate_node_id_clause("TO", &spec.dst)?;
            let edge_id = match spec.id {
                GraphEdgeId::Default => String::new(),
                GraphEdgeId::Explicit(id) => {
                    validate_edge_id_clause(&id)?;
                    id
                }
                GraphEdgeId::Auto => uuid::Uuid::new_v4().to_string(),
            };
            Ok(EdgeInsert {
                src: spec.src,
                dst: spec.dst,
                label: spec.label,
                edge_id,
                properties: properties_and_weight_to_msgpack(spec.properties, spec.weight)?,
                valid_from_ms: spec.valid_from_ms,
                valid_until_ms: spec.valid_until_ms,
            })
        })
        .collect()
}

/// The edges of a native `EdgePutBatch`, their typed properties encoded as a
/// native tagged object. An empty property map stores no properties, as an
/// absent `PROPERTIES` clause does.
pub fn edge_inserts_from_writes(writes: Vec<EdgeWrite>) -> Result<Vec<EdgeInsert>, DdlError> {
    writes
        .into_iter()
        .map(|write| {
            validate_node_id_clause("FROM", write.src.as_str())?;
            validate_node_id_clause("TO", write.dst.as_str())?;
            validate_edge_id_clause(&write.edge_id)?;
            let properties = nodedb_graph::encode_edge_properties(write.properties)
                .map_err(|e| DdlError::internal(format!("edge properties encode error: {e}")))?;
            Ok(EdgeInsert {
                src: write.src.as_str().to_owned(),
                dst: write.dst.as_str().to_owned(),
                label: write.label,
                edge_id: write.edge_id,
                properties,
                valid_from_ms: write.valid_from_ms,
                valid_until_ms: write.valid_until_ms,
            })
        })
        .collect()
}

/// Insert `edges` into `collection` as one unit. The command tag counts the
/// edges written.
pub async fn insert_edges(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: String,
    edges: Vec<EdgeInsert>,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    admit_edge_write(
        state,
        identity,
        database_id,
        EdgeWriteKind::Insert,
        &collection,
        edges.len(),
    )?;
    for edge in &edges {
        if edge.src.is_empty() || edge.dst.is_empty() {
            return Err(ddl_err("42601", "GRAPH INSERT EDGE requires FROM and TO"));
        }
        validate_node_id_clause("FROM", &edge.src)?;
        validate_node_id_clause("TO", &edge.dst)?;
        validate_edge_label(&edge.label)?;
        validate_edge_id_clause(&edge.edge_id)?;
        check_valid_interval(&collection, edge)?;
    }
    let tenant_id = identity.tenant_id;

    // Flags the collection edge-bearing so a later predicate DELETE routes through
    // OLLP instead of the fast path. Idempotent.
    crate::control::planner::implicit_edges::mark_collection_edge_bearing(
        state,
        CollectionKey::from_bare(database_id, &collection),
        tenant_id,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    let surrogates = endpoint_surrogates(
        state,
        database_id,
        tenant_id,
        &collection,
        &edges
            .iter()
            .flat_map(|edge| [edge.src.as_str(), edge.dst.as_str()])
            .collect::<Vec<_>>(),
    )
    .await?;
    let prepared = edges
        .into_iter()
        .map(|edge| prepare_edge(state, identity, database_id, &collection, edge, &surrogates))
        .collect::<Result<Vec<_>, _>>()?;

    // In a transaction, an insert stages into `GraphTxnOverlay` instead of applying now
    // (COMMIT replays, ROLLBACK discards); a cross-shard edge stages into both endpoints.
    let affected = if in_transaction_block(txn_ctx) {
        stage_edges(state, tenant_id, database_id, prepared, txn_ctx).await?
    } else {
        write_edge_unit(
            state,
            tenant_id,
            database_id,
            EdgeWriteKind::Insert,
            prepared,
        )
        .await?
    };

    Ok(vec![DdlResult::Status {
        command: "INSERT EDGE".to_string(),
        rows_affected: Some(affected),
    }])
}

/// Apply the shared valid-time clause rule to one edge. A native batch
/// never reaches the SQL parser, so it gets the same typed error and
/// SQLSTATE as the parsed statement here.
fn check_valid_interval(collection: &str, edge: &EdgeInsert) -> Result<(), DdlError> {
    clause_interval(
        "GRAPH INSERT EDGE",
        collection,
        edge.valid_from_ms,
        edge.valid_until_ms,
    )
    .map(|_| ())
    .map_err(|fault| DdlError::from_error(&crate::Error::from(fault)))
}

/// Build one edge's `EdgePut` and run it through the collection's write
/// policy. This handler dispatches as trusted internal work, so nothing
/// downstream resolves a policy: the policy decides the `PROPERTIES` image
/// here, per edge, before staging.
fn prepare_edge(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    edge: EdgeInsert,
    surrogates: &std::collections::HashMap<String, Surrogate>,
) -> Result<PreparedEdge, DdlError> {
    let EdgeInsert {
        src,
        dst,
        label,
        edge_id,
        properties,
        valid_from_ms,
        valid_until_ms,
    } = edge;
    // Dual-home: a cross-shard edge must be written on the home vShard of
    // both src and dst, or reverse/IN traversal never finds it.
    let homes = RecordHomes::edge(&src, &dst);
    let src_surrogate = bound_surrogate(surrogates, &src)?;
    let dst_surrogate = bound_surrogate(surrogates, &dst)?;
    let op = super::edge_rls::resolve_edge_write_rls(
        state,
        identity,
        database_id,
        GraphOp::EdgePut {
            collection: QualifiedCollection::new(database_id, collection),
            src_id: src,
            label,
            dst_id: dst,
            edge_id,
            properties,
            src_surrogate,
            dst_surrogate,
            valid_from_ms,
            valid_until_ms,
        },
    )?;
    Ok(PreparedEdge { op, homes })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::ddl_ast::GraphProperties;
    use nodedb_types::NodeId;

    fn spec(src: &str, dst: &str) -> GraphEdgeSpec {
        GraphEdgeSpec {
            src: src.to_string(),
            label: "KNOWS".to_string(),
            dst: dst.to_string(),
            id: GraphEdgeId::Default,
            properties: GraphProperties::None,
            weight: None,
            valid_from_ms: None,
            valid_until_ms: None,
        }
    }

    #[test]
    fn edge_inserts_reject_nul_bytes_in_endpoints() {
        let err = edge_inserts_from_specs(vec![spec("a\0b", "c")])
            .expect_err("src NUL byte must be rejected");
        assert_eq!(err.sqlstate, "42601");

        let err = edge_inserts_from_specs(vec![spec("a", "b\0c")])
            .expect_err("dst NUL byte must be rejected");
        assert_eq!(err.sqlstate, "42601");

        let err = edge_inserts_from_writes(vec![EdgeWrite {
            src: NodeId::from_validated("a\0x".to_string()),
            label: "KNOWS".to_string(),
            dst: NodeId::from_validated("y".to_string()),
            edge_id: String::new(),
            properties: std::collections::HashMap::new(),
            valid_from_ms: None,
            valid_until_ms: None,
        }])
        .expect_err("native EdgeWrite src NUL byte must be rejected");
        assert_eq!(err.sqlstate, "42601");
    }

    #[test]
    fn edge_inserts_reject_the_reserved_document_edge_prefix() {
        let mut explicit = spec("a", "b");
        explicit.id = GraphEdgeId::Explicit("_doc:7".to_string());
        let err = edge_inserts_from_specs(vec![explicit])
            .expect_err("a GRAPH INSERT EDGE ID in the reserved range must be rejected");
        assert_eq!(err.sqlstate, "42601");

        let err = edge_inserts_from_writes(vec![EdgeWrite {
            src: NodeId::from_validated("a".to_string()),
            label: "KNOWS".to_string(),
            dst: NodeId::from_validated("b".to_string()),
            edge_id: "_doc:7".to_string(),
            properties: std::collections::HashMap::new(),
            valid_from_ms: None,
            valid_until_ms: None,
        }])
        .expect_err("a native EdgeWrite ID in the reserved range must be rejected");
        assert_eq!(err.sqlstate, "42601");
    }
}
