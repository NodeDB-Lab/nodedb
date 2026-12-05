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
mod tests {
    use super::*;

    fn tenant() -> TenantId {
        TenantId::new(1)
    }

    fn coll_key(coll: &str) -> (DatabaseId, TenantId, String) {
        (DatabaseId::new(1), tenant(), coll.to_string())
    }

    /// The neighbours merge of `node` over the durable edges `(src, label,
    /// dst)`, sorted.
    fn neighbors(
        overlay: &GraphTxnOverlay,
        collection: Option<&str>,
        labels: &[&str],
        node: &str,
        direction: Direction,
        durable_edges: &[(&str, &str, &str)],
    ) -> Vec<(String, String)> {
        let scope = StagedHopScope {
            database_id: DatabaseId::new(1),
            tenant: tenant(),
            collection,
            edge_labels: labels,
        };
        let durable_of = |pass: Direction| {
            let mut rows = Vec::new();
            for &(src, label, dst) in durable_edges {
                if matches!(pass, Direction::Out | Direction::Both) && src == node {
                    rows.push((label.to_string(), dst.to_string(), String::new()));
                }
                if matches!(pass, Direction::In | Direction::Both) && dst == node {
                    rows.push((label.to_string(), src.to_string(), String::new()));
                }
            }
            rows
        };
        let mut out: Vec<(String, String)> =
            merge_graph_txn_overlay_neighbors(overlay, &scope, node, direction, durable_of)
                .expect("merge")
                .into_iter()
                .map(|(l, n, _)| (l, n))
                .collect();
        out.sort();
        out
    }

    fn pair(l: &str, n: &str) -> (String, String) {
        (l.to_string(), n.to_string())
    }

    #[test]
    fn staged_put_added_for_out_direction() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();

        let out = neighbors(&overlay, None, &[], "a", Direction::Out, &[]);
        assert_eq!(out, vec![pair("knows", "b")]);
    }

    #[test]
    fn staged_put_added_for_in_direction() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();

        let out = neighbors(&overlay, None, &[], "b", Direction::In, &[]);
        assert_eq!(out, vec![pair("knows", "a")]);
    }

    #[test]
    fn tombstoned_durable_edge_excluded() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "c")
            .unwrap();

        let durable = [("a", "knows", "c")];
        let out = neighbors(&overlay, None, &[], "a", Direction::Out, &durable);
        assert!(out.is_empty());
    }

    /// A named collection merges only that collection's staged writes.
    /// Another collection's put and tombstone leave its neighbours alone.
    /// No collection spans every collection.
    #[test]
    fn a_named_collection_merges_only_its_own_staged_writes() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "c", Vec::new())
            .unwrap();
        overlay
            .stage_edge_put(coll_key("other"), "a", "knows", "d", Vec::new())
            .unwrap();
        overlay
            .stage_edge_delete(coll_key("other"), "a", "knows", "b")
            .unwrap();
        let durable = [("a", "knows", "b")];

        let scoped = neighbors(&overlay, Some("g"), &[], "a", Direction::Out, &durable);
        assert_eq!(scoped, vec![pair("knows", "b"), pair("knows", "c")]);

        let spanning = neighbors(&overlay, None, &[], "a", Direction::Out, &durable);
        assert_eq!(spanning, vec![pair("knows", "c"), pair("knows", "d")]);
    }

    /// `Both` reads the incoming pass by destination: deleting `a -> b`
    /// removes `a` from the neighbours of `b`.
    #[test]
    fn both_drops_a_deleted_in_edge_queried_from_its_destination() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();
        let durable = [("a", "knows", "b")];

        let out = neighbors(&overlay, Some("g"), &[], "b", Direction::Both, &durable);
        assert!(out.is_empty(), "{out:?}");
    }

    /// Deleting the reverse edge `b -> a` beside a live `a -> b` removes
    /// only the reverse row.
    #[test]
    fn both_drops_only_the_deleted_reverse_edge() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "b", "knows", "a")
            .unwrap();
        let durable = [("a", "knows", "b"), ("b", "knows", "a")];

        let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
        assert_eq!(out, vec![pair("knows", "b")]);
    }

    /// A staged reverse put `b -> a` beside a durable `a -> b` is a second
    /// physical edge, so `Both` returns a row for each.
    #[test]
    fn both_keeps_a_staged_reverse_put_beside_the_forward_edge() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "b", "knows", "a", Vec::new())
            .unwrap();
        let durable = [("a", "knows", "b")];

        let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
        assert_eq!(out, vec![pair("knows", "b"), pair("knows", "b")]);
        let out = neighbors(&overlay, None, &[], "a", Direction::Both, &durable);
        assert_eq!(out, vec![pair("knows", "b"), pair("knows", "b")]);
    }

    /// A self-loop is one edge. `Both` lists a durable self-loop and a
    /// staged self-loop once each, and a tombstoned one not at all.
    #[test]
    fn both_lists_a_self_loop_once() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "x", "l", "x", Vec::new())
            .unwrap();
        let durable = [("a", "l", "b"), ("a", "l", "a")];
        for collection in [Some("g"), None] {
            let out = neighbors(&overlay, collection, &[], "a", Direction::Both, &durable);
            assert_eq!(out, vec![pair("l", "a"), pair("l", "b")], "{collection:?}");
            let out = neighbors(&overlay, collection, &[], "x", Direction::Both, &[]);
            assert_eq!(out, vec![pair("l", "x")], "{collection:?}");
            let out = neighbors(&overlay, collection, &["l"], "x", Direction::In, &[]);
            assert_eq!(out, vec![pair("l", "x")], "{collection:?}");
        }

        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "l", "a")
            .unwrap();
        let out = neighbors(&overlay, Some("g"), &[], "a", Direction::Both, &durable);
        assert_eq!(out, vec![pair("l", "b")]);
    }

    #[test]
    fn label_filter_excludes_non_matching_staged_edge() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "other_label", "b", Vec::new())
            .unwrap();

        let out = neighbors(&overlay, None, &["knows"], "a", Direction::Out, &[]);
        assert!(out.is_empty());
    }

    #[test]
    fn label_set_keeps_staged_edges_under_any_listed_label() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "works", "c", Vec::new())
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "likes", "d", Vec::new())
            .unwrap();

        let out = neighbors(
            &overlay,
            None,
            &["knows", "works", "absent"],
            "a",
            Direction::Out,
            &[],
        );
        assert_eq!(
            out,
            vec![
                ("knows".to_string(), "b".to_string()),
                ("works".to_string(), "c".to_string()),
            ]
        );
    }

    #[test]
    fn build_delta_carries_staged_edges_and_tombstones() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();
        overlay
            .stage_edge_delete(coll_key("g"), "x", "knows", "y")
            .unwrap();

        let delta =
            build_graph_overlay_delta(&overlay, DatabaseId::new(1), tenant()).expect("delta");
        assert!(!delta.is_empty());
        let out: Vec<_> = delta.out_neighbors("a", &[]).collect();
        assert_eq!(out, vec![("knows", "b")]);
        let inn: Vec<_> = delta.in_neighbors("b", &[]).collect();
        assert_eq!(inn, vec![("knows", "a")]);
        assert!(delta.is_tombstoned("x", "knows", "y"));
    }

    #[test]
    fn build_delta_scopes_to_database_tenant() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();

        // A different database id sees none of the staged edges.
        let delta =
            build_graph_overlay_delta(&overlay, DatabaseId::new(999), tenant()).expect("delta");
        assert!(delta.is_empty());
    }

    #[test]
    fn unrelated_node_unaffected() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", Vec::new())
            .unwrap();

        let out = neighbors(&overlay, None, &[], "z", Direction::Out, &[]);
        assert!(out.is_empty());
    }

    fn quad(src: &str, dst: &str) -> (String, String, String, String) {
        (
            src.to_string(),
            "knows".to_string(),
            dst.to_string(),
            String::new(),
        )
    }

    /// The collection merge folds only the named collection's staged writes:
    /// a tombstone there removes a durable edge, a put there adds one, and
    /// another collection's put is not an edge of this collection.
    #[test]
    fn collection_merge_folds_only_its_own_collection() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "c", "knows", "a", Vec::new())
            .unwrap();
        overlay
            .stage_edge_put(coll_key("other"), "a", "knows", "d", Vec::new())
            .unwrap();

        let out = merge_graph_txn_overlay_collection_edges(
            Some(&overlay),
            &coll_key("g"),
            "a",
            &[],
            Direction::Both,
            vec![quad("a", "b"), quad("a", "e")],
        )
        .expect("merge");
        assert_eq!(out, vec![quad("a", "e"), quad("c", "a")]);
    }

    fn hop_scope<'a>(collection: Option<&'a str>, labels: &'a [&'a str]) -> StagedHopScope<'a> {
        StagedHopScope {
            database_id: DatabaseId::new(1),
            tenant: tenant(),
            collection,
            edge_labels: labels,
        }
    }

    fn durable_hop(label: &str, node: &str) -> (String, String, String, f64) {
        (label.to_string(), node.to_string(), String::new(), 1.0)
    }

    /// In one collection: a tombstone drops a durable edge, a re-put carries
    /// its staged map, a new put joins with its map, and another
    /// collection's put stays out.
    #[test]
    fn staged_hop_pass_folds_its_collection() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "c", vec![0x80])
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "d", vec![0x81])
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "likes", "e", Vec::new())
            .unwrap();
        overlay
            .stage_edge_put(coll_key("other"), "a", "knows", "f", Vec::new())
            .unwrap();

        let mut out = merge_staged_hop_pass(
            &overlay,
            &hop_scope(Some("g"), &["knows"]),
            "a",
            Orientation::Out,
            vec![
                durable_hop("knows", "b"),
                durable_hop("knows", "c"),
                durable_hop("knows", "z"),
            ],
        )
        .expect("merge");
        out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        assert_eq!(
            out,
            vec![
                (
                    "knows".to_string(),
                    "c".to_string(),
                    String::new(),
                    1.0,
                    Some(vec![0x80u8])
                ),
                (
                    "knows".to_string(),
                    "d".to_string(),
                    String::new(),
                    1.0,
                    Some(vec![0x81u8])
                ),
                (
                    "knows".to_string(),
                    "z".to_string(),
                    String::new(),
                    1.0,
                    None
                ),
            ]
        );
    }

    /// An incoming pass resolves each row to its physical `(src, dst)`.
    #[test]
    fn staged_hop_pass_reads_incoming_edges_by_destination() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "x", "knows", "a")
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "y", "knows", "a", vec![0x80])
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "w", Vec::new())
            .unwrap();

        let mut out = merge_staged_hop_pass(
            &overlay,
            &hop_scope(Some("g"), &[]),
            "a",
            Orientation::In,
            vec![durable_hop("knows", "x"), durable_hop("knows", "v")],
        )
        .expect("merge");
        out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        assert_eq!(
            out,
            vec![
                (
                    "knows".to_string(),
                    "v".to_string(),
                    String::new(),
                    1.0,
                    None
                ),
                (
                    "knows".to_string(),
                    "y".to_string(),
                    String::new(),
                    1.0,
                    Some(vec![0x80u8])
                ),
            ]
        );
    }

    /// A label-only hop folds every collection's writes and carries no map.
    #[test]
    fn staged_hop_pass_without_collection_spans_collections() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();
        overlay
            .stage_edge_put(coll_key("other"), "a", "knows", "f", vec![0x80])
            .unwrap();

        let mut out = merge_staged_hop_pass(
            &overlay,
            &hop_scope(None, &[]),
            "a",
            Orientation::Out,
            vec![durable_hop("knows", "b")],
        )
        .expect("merge");
        out.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        assert_eq!(
            out,
            vec![(
                "knows".to_string(),
                "f".to_string(),
                String::new(),
                1.0,
                None
            )]
        );
    }

    #[test]
    fn collection_merge_without_overlay_sorts_and_dedups() {
        let out = merge_graph_txn_overlay_collection_edges(
            None,
            &coll_key("g"),
            "a",
            &[],
            Direction::Both,
            vec![quad("a", "z"), quad("a", "b"), quad("a", "z")],
        )
        .expect("merge");
        assert_eq!(out, vec![quad("a", "b"), quad("a", "z")]);
    }

    #[test]
    fn staged_hop_pass_preserves_distinct_parallel_edge_ids() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete_with_id(coll_key("g"), "a", "knows", "b", "e1")
            .unwrap();
        overlay
            .stage_edge_put_with_id(coll_key("g"), "a", "knows", "b", "e3", vec![0x82])
            .unwrap();

        let mut out = merge_staged_hop_pass(
            &overlay,
            &hop_scope(Some("g"), &["knows"]),
            "a",
            Orientation::Out,
            vec![
                ("knows".to_string(), "b".to_string(), "e1".to_string(), 1.0),
                ("knows".to_string(), "b".to_string(), "e2".to_string(), 2.5),
            ],
        )
        .expect("merge");
        out.sort_by(|a, b| a.2.cmp(&b.2));
        assert_eq!(
            out,
            vec![
                (
                    "knows".to_string(),
                    "b".to_string(),
                    "e2".to_string(),
                    2.5,
                    None
                ),
                (
                    "knows".to_string(),
                    "b".to_string(),
                    "e3".to_string(),
                    1.0,
                    Some(vec![0x82u8])
                ),
            ]
        );
    }
}
