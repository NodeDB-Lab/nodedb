// SPDX-License-Identifier: BUSL-1.1

//! Shared error constructor and catalog gating for the protocol-neutral
//! graph-ops handlers (and `match_ops`, a sibling of this module's parent).

use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;
use crate::engine::graph::edge_store::stats::CollectionStats;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::GraphOp;
use nodedb_types::QualifiedCollection;

use super::super::super::result::DdlError;

/// Build a [`DdlError`] from an ANSI SQLSTATE code and a message.
///
/// The SQLSTATE and message reach the client unchanged.
pub(super) fn ddl_err(sqlstate: &str, message: impl Into<String>) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Gate a named collection on catalog `is_active`: a plain `DROP COLLECTION`
/// (no PURGE) only flips `is_active=false` in the catalog and does not
/// reclaim edges/CSR, so graph reads must independently hide it until UNDROP
/// or a hard purge. Mirrors base-engine `SELECT ... FROM c` behavior on a
/// soft-dropped collection (not-found/deactivated).
///
/// Shared by `SHOW GRAPH STATS '<collection>'`, `GRAPH RAG FUSION`, and
/// `MATCH ... IN c` so the not-found / deactivated semantics can't drift
/// between the three call sites.
pub(crate) fn ensure_collection_active(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    match catalog.get_collection(database_id, tenant_id, name) {
        Ok(Some(c)) if c.is_active => Ok(()),
        Ok(Some(_)) => Err(ddl_err(
            "42P01",
            format!("collection '{name}' is deactivated"),
        )),
        _ => Err(ddl_err("42P01", format!("collection '{name}' not found"))),
    }
}

/// Gate an edge collection a `MATCH ... IN c` reads. Edge writes accept a
/// collection that has no catalog row, so a collection made only by
/// `GRAPH INSERT EDGE` reads like any other. A collection that exists and is
/// soft-dropped stays hidden until UNDROP or a hard purge.
pub(crate) fn ensure_edge_collection_readable(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    match catalog.get_collection(database_id, tenant_id, name) {
        Ok(Some(c)) if !c.is_active => Err(ddl_err(
            "42P01",
            format!("collection '{name}' is deactivated"),
        )),
        Ok(_) => Ok(()),
        Err(e) => Err(DdlError::internal(format!("collection catalog read: {e}"))),
    }
}

/// Gate `GRAPH ALGO` / `GRAPH NEIGHBORS` / `GRAPH TRAVERSE` / `GRAPH PATH` on
/// collection existence.
///
/// A collection registered in the catalog passes immediately if active (and
/// fails with `42P01` if soft-dropped). Because `GRAPH INSERT EDGE` permits
/// edge-only collections without a prior `CREATE COLLECTION`, an absent
/// catalog entry falls back to checking whether the graph store actually holds
/// any edges/nodes for `name`; an unknown collection with neither catalog row
/// nor stored graph data fails with `42P01`.
pub(super) async fn ensure_graph_collection_exists(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
) -> Result<(), DdlError> {
    let catalog = state.credentials.catalog();
    match catalog.get_collection(database_id, tenant_id.as_u64(), name) {
        Ok(Some(c)) if c.is_active => return Ok(()),
        Ok(Some(_)) => {
            return Err(ddl_err(
                "42P01",
                format!("collection '{name}' is deactivated"),
            ));
        }
        Ok(None) => {}
        Err(e) => return Err(DdlError::internal(format!("collection catalog read: {e}"))),
    }

    let plan = PhysicalPlan::Graph(GraphOp::Stats {
        collection: Some(QualifiedCollection::new(database_id, name)),
        as_of: Some(i64::MAX),
    });
    let payloads = crate::control::server::graph_dispatch::scatter_to_graph_owners(
        state,
        tenant_id,
        database_id,
        plan,
        false,
        Some(name.to_string()),
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("graph collection check failed", &e))?;

    for payload in payloads {
        if payload.as_bytes().is_empty() {
            continue;
        }
        let entries: Vec<CollectionStats> = zerompk::from_msgpack(payload.as_bytes())
            .map_err(|e| DdlError::internal(format!("graph stats decode failed: {e}")))?;
        if entries
            .iter()
            .any(|e| e.edge_count > 0 || e.distinct_node_count > 0 || !e.logical_edges.is_empty())
        {
            return Ok(());
        }
    }

    Err(ddl_err("42P01", format!("collection '{name}' not found")))
}
