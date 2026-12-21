// SPDX-License-Identifier: BUSL-1.1

//! Read-your-own-writes merge for GRAPH reads.
//!
//! The durable neighbor list a CSR partition returns reflects only
//! committed state. When a request carries a `txn_id` with a staged
//! `GraphTxnOverlay`, these functions fold that transaction's pending edge
//! writes into the durable result: staged tombstones subtract a durable
//! neighbor, staged puts add one.
//!
//! - `Neighbors`: [`merge_graph_txn_overlay_neighbors`].
//! - `Hop`, `Path` and `Subgraph`: [`build_graph_overlay_delta`], pushed
//!   into the walk.
//! - `NeighborsMulti`, the hop of the `GRAPH TRAVERSE` / `GRAPH PATH` walk
//!   coordinators: [`merge_staged_hop_pass`], which also carries each staged
//!   put's property map to the edge predicate and the returned properties.
//!
//! Each merge reads one orientation at a time, so every row resolves to its
//! physical `(src, dst)`. A `Both` read runs an outgoing pass, then an
//! incoming pass.
//!
//! Pure function, not a `CoreLoop` method: callers resolve the overlay via
//! `self.graph_txn_overlays.get(&txn_id)` and pass it in, so this logic is
//! unit-testable without constructing a full `CoreLoop`.

use std::collections::HashSet;

use crate::data::executor::handlers::graph_edge_predicate::Orientation;
use crate::data::executor::handlers::transaction::overlay::{GraphCollKey, GraphTxnOverlay};
use crate::engine::graph::csr::GraphOverlayDelta;
use crate::engine::graph::edge_store::Direction;
use crate::types::TenantId;
use nodedb_graph::csr::index::LabelFilter;
use nodedb_types::DatabaseId;

/// Translate a transaction's [`GraphTxnOverlay`] into a shared-crate
/// [`GraphOverlayDelta`] scoped to `(database_id, tenant)`, for the `Hop`,
/// `Path` and `Subgraph` read-your-own-writes walks. The walk follows staged
/// edges through staged-only nodes.
pub(in crate::data::executor) fn build_graph_overlay_delta(
    overlay: &GraphTxnOverlay,
    database_id: DatabaseId,
    tenant: TenantId,
) -> crate::Result<GraphOverlayDelta> {
    let mut delta = GraphOverlayDelta::new();
    for (_coll, (src, label, dst, edge_id), props) in
        overlay.staged_edge_puts(database_id, tenant)?
    {
        // Suppress any durable version of the same 5-tuple identity so updated
        // properties/weights replace rather than duplicate it.
        delta.stage_tombstone_with_id(&src, &label, &dst, &edge_id);
        let weight = nodedb_graph::csr::weights::extract_weight_from_properties(&props);
        delta.stage_edge_with_id(&src, &label, &dst, &edge_id, weight);
    }
    for (src, label, dst, edge_id) in overlay.all_tombstones(database_id, tenant)? {
        delta.stage_tombstone_with_id(&src, &label, &dst, &edge_id);
    }
    Ok(delta)
}

/// The property images of a transaction's staged edge puts, keyed by
/// `(collection, src, label, dst, edge_id)`, for a MATCH's relationship
/// properties: a staged put's map replaces the stored one. `collection`
/// limits the map to the MATCH's `IN '<collection>'`. `None` spans every
/// collection.
pub(in crate::data::executor) fn staged_edge_property_map(
    overlay: &GraphTxnOverlay,
    database_id: DatabaseId,
    tenant: TenantId,
    collection: Option<&str>,
) -> crate::Result<crate::engine::graph::pattern::executor::StagedEdgeProperties> {
    Ok(overlay
        .staged_edge_puts(database_id, tenant)?
        .into_iter()
        .filter(|(coll, _, _)| collection.is_none_or(|c| c == coll))
        .map(|(coll, (src, label, dst, edge_id), image)| ((coll, src, label, dst, edge_id), image))
        .collect())
}

/// Merge a transaction's staged GRAPH edge writes into the durable `(label,
/// node, edge_id)` neighbours of `node_id` in `direction`.
///
/// `durable_of` reads the durable neighbours of one orientation. Each pass
/// merges through [`merge_staged_hop_pass`], so `scope.collection` limits
/// the staged writes to one collection, and `None` spans every collection.
/// A `Both` read is an outgoing pass, then an incoming pass. Each row then
/// resolves to its physical edge, so a staged tombstone removes only that
/// edge, and a staged put joins unless that same edge is already present.
/// The incoming pass of a `Both` read skips a self-loop, durable or staged,
/// so each physical edge appears once.
pub(in crate::data::executor) fn merge_graph_txn_overlay_neighbors(
    overlay: &GraphTxnOverlay,
    scope: &StagedHopScope<'_>,
    node_id: &str,
    direction: Direction,
    durable_of: impl Fn(Direction) -> Vec<(String, String, String)>,
) -> crate::Result<Vec<(String, String, String)>> {
    let mut merged: Vec<(String, String, String)> = Vec::new();
    for &pass in Orientation::passes(direction) {
        let durable: Vec<(String, String, String, f64)> = durable_of(pass.direction())
            .into_iter()
            .map(|(l, n, eid)| (l, n, eid, 1.0))
            .collect();
        merged.extend(
            merge_staged_hop_pass(overlay, scope, node_id, pass, durable)?
                .into_iter()
                .filter(|(_, node, _, _, _)| pass.keeps_row(direction, node_id, node))
                .map(|(label, node, eid, _, _)| (label, node, eid)),
        );
    }
    Ok(merged)
}

/// Merge a transaction's staged edge writes in one collection into the
/// durable `(src, label, dst, edge_id)` edges of `node_id`, respecting
/// `direction` and `edge_labels`. An empty `edge_labels` keeps every staged
/// edge. Otherwise a staged edge whose label is any listed label passes. A
/// staged tombstone removes a durable edge. A staged put adds an edge the
/// durable list lacks. The result is sorted and holds no duplicates. Returns
/// `durable` sorted when `overlay` is `None`.
pub(in crate::data::executor) fn merge_graph_txn_overlay_collection_edges(
    overlay: Option<&GraphTxnOverlay>,
    coll_key: &GraphCollKey,
    node_id: &str,
    edge_labels: &[&str],
    direction: Direction,
    durable: Vec<(String, String, String, String)>,
) -> crate::Result<Vec<(String, String, String, String)>> {
    let mut merged: std::collections::BTreeSet<(String, String, String, String)> =
        durable.into_iter().collect();
    let Some(overlay) = overlay else {
        return Ok(merged.into_iter().collect());
    };
    let mut kept = std::collections::BTreeSet::new();
    for (src, label, dst, edge_id) in merged {
        if !overlay.is_edge_tombstoned_with_id(coll_key, &src, &label, &dst, &edge_id)? {
            kept.insert((src, label, dst, edge_id));
        }
    }
    merged = kept;
    let label_matches = |label: &str| LabelFilter::keeps_name(edge_labels, label);
    if matches!(direction, Direction::Out | Direction::Both) {
        for (label, dst, edge_id, _) in overlay.edges_for_src_with_id(coll_key, node_id)? {
            if label_matches(&label) {
                merged.insert((node_id.to_string(), label, dst, edge_id));
            }
        }
    }
    if matches!(direction, Direction::In | Direction::Both) {
        for (label, src, edge_id, _) in overlay.edges_for_dst_with_id(coll_key, node_id)? {
            if label_matches(&label) {
                merged.insert((src, label, node_id.to_string(), edge_id));
            }
        }
    }
    Ok(merged.into_iter().collect())
}

/// The scope a `NeighborsMulti` hop merges its transaction's staged edge
/// writes in.
pub(in crate::data::executor) struct StagedHopScope<'a> {
    pub database_id: DatabaseId,
    pub tenant: TenantId,
    /// Collection scope, or `None` for a label-only hop over every
    /// collection.
    pub collection: Option<&'a str>,
    /// Empty keeps every staged edge. Otherwise an edge with any listed label.
    pub edge_labels: &'a [&'a str],
}

/// One neighbour row of an oriented pass after the staged merge:
/// `(label, neighbour, edge_id, weight, staged properties)`. The staged
/// properties are the map of a put this transaction staged for the crossed
/// edge in the hop's collection, and `None` for a label-only hop.
pub(in crate::data::executor) type StagedNeighbor = (String, String, String, f64, Option<Vec<u8>>);

/// Merge a transaction's staged edge writes into one oriented pass of a
/// `NeighborsMulti` hop from `node`.
///
/// - A durable edge the transaction tombstoned drops out.
/// - A durable edge the transaction re-put carries the staged map (and its weight).
/// - A staged put the durable list lacks joins, with its staged map, when
///   its label passes `scope.edge_labels`.
pub(in crate::data::executor) fn merge_staged_hop_pass(
    overlay: &GraphTxnOverlay,
    scope: &StagedHopScope<'_>,
    node: &str,
    pass: Orientation,
    durable: Vec<(String, String, String, f64)>,
) -> crate::Result<Vec<StagedNeighbor>> {
    let StagedHopScope {
        database_id,
        tenant,
        collection,
        edge_labels,
    } = *scope;
    let coll_key: Option<GraphCollKey> = collection.map(|c| (database_id, tenant, c.to_owned()));
    let mut merged: Vec<StagedNeighbor> = Vec::with_capacity(durable.len());
    for (label, other, edge_id, durable_weight) in durable {
        let (src, dst) = pass.endpoints(node, &other);
        let (tombstoned, staged) = match &coll_key {
            Some(key) => (
                overlay.is_edge_tombstoned_with_id(key, src, &label, dst, &edge_id)?,
                overlay.staged_edge_properties_with_id(key, src, &label, dst, &edge_id)?,
            ),
            None => (
                overlay.is_edge_tombstoned_any_collection_with_id(
                    database_id,
                    tenant,
                    src,
                    &label,
                    dst,
                    &edge_id,
                )?,
                None,
            ),
        };
        if !tombstoned {
            let weight = staged.as_deref().map_or(
                durable_weight,
                nodedb_graph::csr::weights::extract_weight_from_properties,
            );
            merged.push((label, other, edge_id, weight, staged));
        }
    }

    let extract_w = nodedb_graph::csr::weights::extract_weight_from_properties;
    let staged_rows: Vec<StagedNeighbor> = match (&coll_key, pass) {
        (Some(key), Orientation::Out) => overlay
            .edges_for_src_with_id(key, node)?
            .into_iter()
            .map(|(label, dst, eid, props)| {
                let w = extract_w(&props);
                (label, dst, eid, w, Some(props))
            })
            .collect(),
        (Some(key), Orientation::In) => overlay
            .edges_for_dst_with_id(key, node)?
            .into_iter()
            .map(|(label, src, eid, props)| {
                let w = extract_w(&props);
                (label, src, eid, w, Some(props))
            })
            .collect(),
        (None, Orientation::Out) => overlay
            .edges_for_src_any_collection_with_id(database_id, tenant, node)?
            .into_iter()
            .map(|(label, dst, eid, props)| {
                let w = extract_w(&props);
                (label, dst, eid, w, None)
            })
            .collect(),
        (None, Orientation::In) => overlay
            .edges_for_dst_any_collection_with_id(database_id, tenant, node)?
            .into_iter()
            .map(|(label, src, eid, props)| {
                let w = extract_w(&props);
                (label, src, eid, w, None)
            })
            .collect(),
    };
    if staged_rows.is_empty() {
        return Ok(merged);
    }
    let mut present: HashSet<(String, String, String)> = merged
        .iter()
        .map(|(label, other, eid, _, _)| (label.clone(), other.clone(), eid.clone()))
        .collect();
    for (label, other, eid, weight, staged) in staged_rows {
        if !LabelFilter::keeps_name(edge_labels, &label) {
            continue;
        }
        if present.insert((label.clone(), other.clone(), eid.clone())) {
            merged.push((label, other, eid, weight, staged));
        }
    }
    Ok(merged)
}

#[cfg(test)]
#[path = "graph_txn_merge_tests.rs"]
mod tests;
