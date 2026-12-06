// SPDX-License-Identifier: Apache-2.0

//! In-transaction graph overlay, expressed purely as node/label strings.
//!
//! A traversal running inside a transaction must observe that transaction's
//! own not-yet-durable edge writes and deletes (read-your-own-writes),
//! including through nodes that are reachable only via a staged edge and thus
//! have no durable CSR surrogate. This type carries exactly that staged state
//! for one traversal scope, built from plain strings so the shared crate
//! stays free of any host-specific overlay type.
//!
//! It is consumed by [`crate::csr::CsrIndex::traverse_bfs`] and
//! [`crate::csr::CsrIndex::subgraph`]: staged out/in edges are unioned into
//! the discovered set, and staged tombstones subtract durable edges.

use std::collections::{HashMap, HashSet};

use crate::csr::index::LabelFilter;

/// Staged, not-yet-durable graph edges and deletes for one traversal scope.
///
/// `out_edges`/`in_edges` mirror each other: [`Self::stage_edge`] (and
/// [`Self::stage_edge_with_id`]) inserts into both so out- and in-neighbour
/// lookups are each O(1) on the node string.
#[derive(Debug, Default, Clone)]
pub struct GraphOverlayDelta {
    /// Staged out-edges keyed by source node: `src -> [(label, dst, edge_id, weight)]`.
    out_edges: HashMap<String, Vec<(String, String, String, f64)>>,
    /// Staged in-edges keyed by destination node: `dst -> [(label, src, edge_id, weight)]`.
    in_edges: HashMap<String, Vec<(String, String, String, f64)>>,
    /// Staged deleted edges as `(src, label, dst, edge_id)`.
    tombstones: HashSet<(String, String, String, String)>,
    /// True when any staged edge carries weight != 1.0.
    has_weights: bool,
}

impl GraphOverlayDelta {
    /// An empty overlay.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a staged simple edge `src -[label]-> dst` (`edge_id = ""`, `weight = 1.0`).
    pub fn stage_edge(&mut self, src: &str, label: &str, dst: &str) {
        self.stage_edge_with_id(src, label, dst, "", 1.0);
    }

    /// Record a staged edge `src -[label, edge_id]-> dst` with `weight`.
    pub fn stage_edge_with_id(
        &mut self,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
        weight: f64,
    ) {
        if weight != 1.0 {
            self.has_weights = true;
        }
        self.out_edges.entry(src.to_string()).or_default().push((
            label.to_string(),
            dst.to_string(),
            edge_id.to_string(),
            weight,
        ));
        self.in_edges.entry(dst.to_string()).or_default().push((
            label.to_string(),
            src.to_string(),
            edge_id.to_string(),
            weight,
        ));
    }

    /// Record a staged deletion of `src -[label]-> dst` (`edge_id = ""`).
    pub fn stage_tombstone(&mut self, src: &str, label: &str, dst: &str) {
        self.stage_tombstone_with_id(src, label, dst, "");
    }

    /// Record a staged deletion of `(src, label, dst, edge_id)`.
    pub fn stage_tombstone_with_id(&mut self, src: &str, label: &str, dst: &str, edge_id: &str) {
        self.tombstones.insert((
            src.to_string(),
            label.to_string(),
            dst.to_string(),
            edge_id.to_string(),
        ));
    }

    /// True when there is no staged state at all — the caller then takes the
    /// durable-only fast path.
    pub fn is_empty(&self) -> bool {
        self.out_edges.is_empty() && self.in_edges.is_empty() && self.tombstones.is_empty()
    }

    /// True when any staged edge carries a non-default (`!= 1.0`) weight.
    pub fn has_weights(&self) -> bool {
        self.has_weights
    }

    /// Staged out-neighbours of `src` as `(label, dst)`. `label_filter` empty
    /// keeps every staged edge. Otherwise an edge whose label is any listed
    /// label passes.
    pub fn out_neighbors<'a>(
        &'a self,
        src: &str,
        label_filter: &'a [&'a str],
    ) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.out_edges.get(src).into_iter().flat_map(move |edges| {
            edges
                .iter()
                .filter(move |(label, _, _, _)| LabelFilter::keeps_name(label_filter, label))
                .map(|(label, dst, _, _)| (label.as_str(), dst.as_str()))
        })
    }

    /// Staged in-neighbours of `dst` as `(label, src)`. `label_filter` empty
    /// keeps every staged edge. Otherwise an edge whose label is any listed
    /// label passes.
    pub fn in_neighbors<'a>(
        &'a self,
        dst: &str,
        label_filter: &'a [&'a str],
    ) -> impl Iterator<Item = (&'a str, &'a str)> {
        self.in_edges.get(dst).into_iter().flat_map(move |edges| {
            edges
                .iter()
                .filter(move |(label, _, _, _)| LabelFilter::keeps_name(label_filter, label))
                .map(|(label, src, _, _)| (label.as_str(), src.as_str()))
        })
    }

    /// Staged out-neighbours of `src` as `(label, dst, edge_id, weight)`.
    pub fn out_neighbors_with_id<'a>(
        &'a self,
        src: &str,
        label_filter: &'a [&'a str],
    ) -> impl Iterator<Item = (&'a str, &'a str, &'a str, f64)> {
        self.out_edges.get(src).into_iter().flat_map(move |edges| {
            edges
                .iter()
                .filter(move |(label, _, _, _)| LabelFilter::keeps_name(label_filter, label))
                .map(|(label, dst, eid, w)| (label.as_str(), dst.as_str(), eid.as_str(), *w))
        })
    }

    /// Staged in-neighbours of `dst` as `(label, src, edge_id, weight)`.
    pub fn in_neighbors_with_id<'a>(
        &'a self,
        dst: &str,
        label_filter: &'a [&'a str],
    ) -> impl Iterator<Item = (&'a str, &'a str, &'a str, f64)> {
        self.in_edges.get(dst).into_iter().flat_map(move |edges| {
            edges
                .iter()
                .filter(move |(label, _, _, _)| LabelFilter::keeps_name(label_filter, label))
                .map(|(label, src, eid, w)| (label.as_str(), src.as_str(), eid.as_str(), *w))
        })
    }

    /// Every node name that appears as an endpoint of a staged edge (as a
    /// source in `out_edges` or a destination in `in_edges`).
    pub fn staged_endpoint_names(&self) -> impl Iterator<Item = &str> {
        self.out_edges
            .keys()
            .chain(self.in_edges.keys())
            .map(String::as_str)
    }

    /// True when a staged edge has `node` as its source or destination.
    pub fn names_node(&self, node: &str) -> bool {
        self.out_edges.contains_key(node) || self.in_edges.contains_key(node)
    }

    /// True when simple edge `(src, label, dst, "")` has been staged-deleted.
    pub fn is_tombstoned(&self, src: &str, label: &str, dst: &str) -> bool {
        self.is_edge_tombstoned(src, label, dst, "")
    }

    /// True when `(src, label, dst, edge_id)` has been staged-deleted.
    pub fn is_edge_tombstoned(&self, src: &str, label: &str, dst: &str, edge_id: &str) -> bool {
        self.tombstones.contains(&(
            src.to_string(),
            label.to_string(),
            dst.to_string(),
            edge_id.to_string(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_by_default() {
        assert!(GraphOverlayDelta::new().is_empty());
    }

    #[test]
    fn staged_edge_visible_both_directions() {
        let mut d = GraphOverlayDelta::new();
        d.stage_edge("a", "knows", "b");
        assert!(!d.is_empty());
        let out: Vec<_> = d.out_neighbors("a", &[]).collect();
        assert_eq!(out, vec![("knows", "b")]);
        let inn: Vec<_> = d.in_neighbors("b", &[]).collect();
        assert_eq!(inn, vec![("knows", "a")]);
    }

    #[test]
    fn label_filter_applied() {
        let mut d = GraphOverlayDelta::new();
        d.stage_edge("a", "knows", "b");
        d.stage_edge("a", "likes", "c");
        let out: Vec<_> = d.out_neighbors("a", &["likes"]).collect();
        assert_eq!(out, vec![("likes", "c")]);
    }

    #[test]
    fn a_label_set_keeps_every_listed_label() {
        let mut d = GraphOverlayDelta::new();
        d.stage_edge("a", "knows", "b");
        d.stage_edge("a", "likes", "c");
        d.stage_edge("a", "hates", "d");
        let out: Vec<_> = d.out_neighbors("a", &["likes", "knows", "nope"]).collect();
        assert_eq!(out, vec![("knows", "b"), ("likes", "c")]);
        let inn: Vec<_> = d.in_neighbors("d", &["knows", "likes"]).collect();
        assert!(inn.is_empty());
        let none: Vec<_> = d.out_neighbors("a", &["nope"]).collect();
        assert!(none.is_empty());
    }

    #[test]
    fn tombstone_only_is_not_empty() {
        let mut d = GraphOverlayDelta::new();
        d.stage_tombstone("a", "knows", "b");
        assert!(!d.is_empty());
        assert!(d.is_tombstoned("a", "knows", "b"));
        assert!(!d.is_tombstoned("a", "knows", "z"));
    }

    #[test]
    fn names_node_covers_staged_endpoints_only() {
        let mut d = GraphOverlayDelta::new();
        d.stage_edge("a", "knows", "b");
        d.stage_tombstone("x", "knows", "y");
        assert!(d.names_node("a"));
        assert!(d.names_node("b"));
        assert!(!d.names_node("x"));
        assert!(!d.names_node("z"));
    }
}
