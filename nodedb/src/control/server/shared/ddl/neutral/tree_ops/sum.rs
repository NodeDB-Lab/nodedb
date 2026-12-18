// SPDX-License-Identifier: BUSL-1.1

//! `SELECT TREE_SUM(column, graph_index, root_id [, collection]) [MAX_DEPTH n]`
//!
//! BFS traversal from `root_id`, summing column values over all descendants
//! plus root. If `collection` is provided, lookups are O(N). Without it,
//! lookups scan all tenant collections (O(N×C)) — pass the collection
//! name for production use.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;
use crate::engine::graph::traversal_options::GraphTraversalOptions;
use crate::types::{DatabaseId, TraceId};

use super::super::super::result::{DdlError, DdlResult};
use super::super::read_gate::CollectionReadGate;
use super::parse::{extract_function_args, extract_number_after, value_to_decimal};
use super::support::{bfs_node_ids, ddl_err};

/// Columns of `tree_sum`.
pub(crate) const TREE_SUM_COLUMNS: &[ColumnSpec] = &[ColumnSpec::new("tree_sum", DdlColType::Text)];

pub async fn tree_sum(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    linearizable: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;
    let upper = sql.to_uppercase();

    // Parse: TREE_SUM(<column>, <graph_index>, '<root_id>' [, '<collection>'])
    let args = extract_function_args(&upper, sql, "TREE_SUM")?;
    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            "TREE_SUM requires (column, graph_index, root_id [, collection])",
        ));
    }
    // The first two arguments are bare identifiers, not string literals.
    let sum_column = parse_ident_token(args[0].trim())?;
    let graph_index = parse_ident_token(args[1].trim())?;
    let root_id = args[2]
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .to_string();
    // A string literal is data: the collection name resolves exactly as
    // written, with no case folding.
    let explicit_collection = args
        .get(3)
        .map(|s| s.trim().trim_matches('\'').trim_matches('"').to_string());

    let max_depth = extract_number_after(&upper, "MAX_DEPTH")?.unwrap_or(100);

    // The set of collections this sum reads is resolved, and authorized, before
    // any traversal runs. With the optional 4th argument it is the one
    // collection named; without it the sum genuinely point-gets from every
    // collection in the tenant, so every one of them is a read the caller must
    // hold a grant for and the first denial ends the statement. Narrowing the
    // sum to the subset a caller happens to be allowed will silently return a
    // smaller total reported as the whole one.
    let gate = CollectionReadGate::for_request(state, identity, database_id)?;
    let collections_to_search: Vec<String> = if let Some(ref coll) = explicit_collection {
        vec![coll.clone()]
    } else {
        state
            .credentials
            .catalog()
            .load_collections_for_tenant(database_id, tenant_id.as_u64())
            // An empty list here skips every grant check and sums to zero.
            .map_err(|e| DdlError::from_error_in_context("load tenant collections", &e))?
            .into_iter()
            .map(|c| c.name)
            .collect()
    };
    for coll_name in &collections_to_search {
        gate.authorize(coll_name)?;
        // The total is arithmetic over `sum_column`, so a redaction rule on it
        // has no honest answer: masking the total will report a figure no tree
        // sums to.
        gate.refuse_if_field_redacted(coll_name, &sum_column, "the tree sum")?;
    }

    // BFS traversal to get all descendant node IDs.
    let dir = crate::engine::graph::edge_store::Direction::Out;
    let bfs_result = crate::control::server::graph_dispatch::cross_core_bfs_with_options(
        state,
        crate::control::server::graph_dispatch::CrossCoreBfsParams {
            tenant_id,
            // Tree-index BFS walks edges by index label; no catalog record maps
            // an index name back to the collection it was built on.
            collection: None,
            database_id,
            start_nodes: vec![root_id.clone()],
            edge_labels: std::slice::from_ref(&graph_index),
            direction: dir,
            max_depth,
            options: &GraphTraversalOptions::default(),
            linearizable,
            // A tree aggregate carries no session transaction.
            txn_id: None,
            // A tree aggregate reads the current tree.
            read_scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        },
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("BFS failed", &e))?;

    let bfs_nodes = bfs_node_ids(&bfs_result.payload)?;

    // Include root itself.
    let mut all_ids: Vec<String> = vec![root_id];
    for id in bfs_nodes {
        if !id.is_empty() && !all_ids.contains(&id) {
            all_ids.push(id);
        }
    }

    // Scan the collection to build a lookup map: doc_id → column_value.
    // More efficient than N point lookups for trees with many nodes.
    // We need to know which collection the graph index was built on.
    // For now, scan using a PointGet per node (the collection is implicit
    // from the graph index name — stored as edge label).
    //
    // Since we don't have a collection→graph_index mapping yet, we sum
    // by looking up each node as a document ID across known collections.
    // This is a limitation — proper graph index metadata will resolve it.
    let mut total = rust_decimal::Decimal::ZERO;

    // Look up each node's document to extract the sum column value.
    // When the collection is specified (4th arg), this is O(N) point lookups.
    // Without it, we fall back to scanning all tenant collections (O(N×C)).
    //
    // Every node's binding in each searched collection resolves first, in one
    // batch per collection at the collection's home. A node unbound in a
    // collection names no row there, so that collection is not read.
    let node_keys: Vec<&[u8]> = all_ids.iter().map(|id| id.as_bytes()).collect();
    let mut bindings: Vec<Vec<Option<nodedb_types::Surrogate>>> =
        Vec::with_capacity(collections_to_search.len());
    for coll_name in &collections_to_search {
        bindings.push(
            crate::control::server::surrogate_exchange::lookup_surrogates_routed(
                state,
                nodedb_types::CollectionKey::from_bare(database_id, coll_name),
                tenant_id,
                &node_keys,
                TraceId::ZERO,
            )
            .await
            .map_err(|e| DdlError::from_error_in_context("surrogate lookup", &e))?,
        );
    }
    for (node_index, node_id) in all_ids.iter().enumerate() {
        for (coll_index, coll_name) in collections_to_search.iter().enumerate() {
            let Some(surrogate) = bindings
                .get(coll_index)
                .and_then(|found| found.get(node_index).copied().flatten())
            else {
                continue;
            };
            let coll_vshard =
                nodedb_types::CollectionKey::from_bare(database_id, coll_name).vshard();
            let pk_bytes = node_id.as_bytes().to_vec();
            let mut get_plan =
                PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointGet {
                    collection: nodedb_types::QualifiedCollection::new(database_id, coll_name),
                    document_id: node_id.clone(),
                    surrogate: Some(surrogate),
                    pk_bytes,
                    rls_filters: Vec::new(),
                    system_time: nodedb_types::SystemTimeScope::Current,
                    valid_at_ms: None,
                    include_version: false,
                });
            gate.inject_rls(&mut get_plan)?;
            // The funnel serves the point read from the collection's owning
            // group, confirmed (`dispatch_utils::owner_read`).
            let resp = crate::control::server::dispatch_utils::dispatch_to_data_plane(
                state,
                tenant_id,
                database_id,
                coll_vshard,
                get_plan,
                TraceId::ZERO,
            )
            .await
            .map_err(|e| DdlError::from_error_in_context("point get failed", &e))?;
            crate::control::local_dispatch::reject_data_plane_error(&resp)
                .map_err(|e| DdlError::from_error_in_context("point get failed", &e))?;
            // A point get answers the row body itself, plain or native.
            // An absent row answers no bytes (`Status::Ok` empty payload or `NotFound`).
            if resp.payload.is_empty() || resp.status != crate::bridge::envelope::Status::Ok {
                continue;
            }
            let doc = crate::data::executor::response_codec::decode_row_body(&resp.payload)
                .map_err(|e| DdlError::from_error_in_context("point get does not decode", &e))?;
            if let Some(val) = doc.get(&sum_column) {
                total += value_to_decimal(val);
                break; // Found in this collection, skip others.
            }
        }
    }

    let mut row = Map::new();
    row.insert("tree_sum".to_string(), JsonValue::String(total.to_string()));

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        ColumnSpec::names(TREE_SUM_COLUMNS),
        vec![row],
    ))])
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_types::{CollectionKey, Surrogate, TenantId};

    use super::*;
    use crate::bridge::dispatch::BridgeResponse;
    use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
    use crate::control::cluster::test_one_node::boot_with_core;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{DatabaseSet, Role};

    fn admin() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            0,
            "tree_sum_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    #[tokio::test]
    async fn tree_sum_propagates_data_plane_point_get_errors() {
        let cluster = boot_with_core(
            |_| {},
            |state, mut side| {
                tokio::spawn(async move {
                    loop {
                        while let Ok(req) = side.request_rx.try_pop() {
                            let resp = match &req.inner.plan {
                                PhysicalPlan::Document(DocumentOp::PointGet { .. }) => Response {
                                    request_id: req.inner.request_id,
                                    status: Status::Error,
                                    attempt: 1,
                                    partial: false,
                                    payload: Payload::empty(),
                                    watermark_lsn: crate::types::Lsn::ZERO,
                                    error_code: Some(Box::new(ErrorCode::Internal {
                                        detail: "disk read fault".into(),
                                    })),
                                    stage_vote: None,
                                    read_vshards: crate::types::ReadShards::new(),
                                    write_set: Vec::new(),
                                },
                                _ => Response {
                                    request_id: req.inner.request_id,
                                    status: Status::Ok,
                                    attempt: 1,
                                    partial: false,
                                    payload: Payload::empty(),
                                    watermark_lsn: crate::types::Lsn::ZERO,
                                    error_code: None,
                                    stage_vote: None,
                                    read_vshards: crate::types::ReadShards::new(),
                                    write_set: Vec::new(),
                                },
                            };
                            side.response_tx
                                .try_push(BridgeResponse { inner: resp })
                                .expect("response queue capacity");
                        }
                        state.poll_and_route_responses();
                        tokio::task::yield_now().await;
                    }
                })
            },
        )
        .await;

        let tenant_id = TenantId::new(1);
        let db_id = DatabaseId::DEFAULT;
        let catalog = cluster.state.credentials.catalog();
        catalog
            .put_collection(
                db_id,
                &StoredCollection::stamped_for_test(1, "emps", "admin"),
            )
            .expect("seed collection");
        catalog
            .put_surrogate(
                CollectionKey::from_bare(db_id, "emps"),
                tenant_id,
                b"root1",
                Surrogate::new(10),
            )
            .expect("seed root surrogate");

        let err = tree_sum(
            &cluster.state,
            &admin(),
            db_id,
            "SELECT TREE_SUM(salary, mgr_idx, 'root1', 'emps')",
            false,
        )
        .await
        .expect_err("PointGet Data Plane failure must abort TREE_SUM instead of summing 0");
        assert!(
            err.message.contains("disk read fault") || err.message.contains("point get"),
            "{err:?}"
        );
    }
}
