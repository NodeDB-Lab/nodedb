// SPDX-License-Identifier: BUSL-1.1

//! Graph serializer for transaction resolve. Turns staged edge post-images
//! into the same WAL sub-record shapes the autocommit path produces. Each
//! edge put and delete carries its two endpoint surrogates, which the overlay
//! does not hold (`entry.rs` collects them from the plan nodes). Edges and
//! label deltas emit in the overlay's merged encoded-key order, a function
//! of the staged state alone, so replicas produce identical ops. A label
//! set is a `HashSet`, so it is sorted before it encodes.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
use nodedb_wal::record::RecordType;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{
    EdgeValidTime, GraphCollKey, GraphTxnOverlay, StagedEdge,
};
use crate::wal::{NodeLabelRedo, RedoSubRecord};

use super::edge_ordinal::EdgeOrdinals;
use super::sink::OpSink;

/// Edge identity key: `(collection, src_id, label, dst_id, edge_id)`. Scoped by
/// collection because `entry.rs` collects surrogates for every touched
/// collection into one map before calling this serializer per collection.
pub(super) type EdgeIdentityKey = (String, String, String, String, String);

/// Per-edge state collected across a transaction's graph ops for resolve.
#[derive(Debug, Clone, Default)]
pub(super) struct EdgeResolveState {
    pub(super) surrogates: Option<(u32, u32)>,
    staged_properties: Option<Option<Vec<u8>>>,
    delete_checks: Vec<(nodedb_types::RlsWriteCheck, Option<Option<Vec<u8>>>)>,
}

impl EdgeResolveState {
    fn record_put(
        &mut self,
        src: nodedb_types::Surrogate,
        dst: nodedb_types::Surrogate,
        props: &[u8],
    ) {
        self.surrogates = Some((src.as_u32(), dst.as_u32()));
        self.staged_properties = Some(Some(props.to_vec()));
    }

    fn record_delete(
        &mut self,
        src: nodedb_types::Surrogate,
        dst: nodedb_types::Surrogate,
        check: nodedb_types::RlsWriteCheck,
    ) {
        self.surrogates = Some((src.as_u32(), dst.as_u32()));
        let pre_image_override = self.staged_properties.clone();
        self.delete_checks.push((check, pre_image_override));
        self.staged_properties = Some(None);
    }
}

fn edge_identity_key(coll: &str, src: &str, label: &str, dst: &str, id: &str) -> EdgeIdentityKey {
    (
        coll.to_string(),
        src.to_string(),
        label.to_string(),
        dst.to_string(),
        id.to_string(),
    )
}

/// Append the redo sub-records for every graph edge post-image staged in
/// `overlay` for `coll_key` to `ops`: every put, then every delete, each in
/// the overlay's encoded edge-key order. `edge_states` carries endpoint
/// surrogates and staged/pending delete policy checks collected from plan nodes.
#[allow(clippy::too_many_arguments)]
pub(super) fn serialize_graph_collection(
    overlay: &GraphTxnOverlay,
    coll_key: &GraphCollKey,
    collection: &str,
    edge_states: &BTreeMap<EdgeIdentityKey, EdgeResolveState>,
    edge_store: &crate::engine::graph::edge_store::EdgeStore,
    crs: &nodedb_crs::CrsContext<'_>,
    ordinals: &EdgeOrdinals<'_>,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    for edge in overlay.iter_staged_edges(coll_key) {
        if let StagedEdge::Put {
            src,
            label,
            dst,
            edge_id,
            properties,
            valid,
        } = edge?
        {
            let key = edge_identity_key(collection, &src, &label, &dst, &edge_id);
            admit_edge_delete_checks(
                coll_key,
                collection,
                &key,
                edge_states,
                edge_store,
                crs,
                false,
            )?;
            ops.push(edge_put_record(
                collection,
                (src, label, dst, edge_id),
                properties,
                valid,
                edge_states,
                ordinals,
            )?);
        }
    }
    for edge in overlay.iter_staged_edges(coll_key) {
        if let StagedEdge::Tombstone {
            src,
            label,
            dst,
            edge_id,
        } = edge?
        {
            let key = edge_identity_key(collection, &src, &label, &dst, &edge_id);
            admit_edge_delete_checks(
                coll_key,
                collection,
                &key,
                edge_states,
                edge_store,
                crs,
                true,
            )?;
            ops.push(edge_delete_record(
                collection,
                (src, label, dst, edge_id),
                edge_states,
                ordinals,
            )?);
        }
    }
    Ok(())
}

fn admit_edge_delete_checks(
    coll_key: &GraphCollKey,
    collection: &str,
    key: &EdgeIdentityKey,
    edge_states: &BTreeMap<EdgeIdentityKey, EdgeResolveState>,
    edge_store: &crate::engine::graph::edge_store::EdgeStore,
    crs: &nodedb_crs::CrsContext<'_>,
    require_check: bool,
) -> crate::Result<()> {
    let checks = edge_states
        .get(key)
        .map_or(&[][..], |s| s.delete_checks.as_slice());
    if checks.is_empty() {
        if require_check {
            return Err(crate::Error::Internal {
                detail: format!(
                    "graph resolve: staged edge delete '{collection}'/'{}'-'{}'->'{}' (id='{}') carries no write policy check",
                    key.1, key.2, key.3, key.4
                ),
            });
        }
        return Ok(());
    }
    let mut durable: Option<Option<Vec<u8>>> = None;
    for (check, staged_override) in checks {
        let props = match staged_override {
            Some(overridden) => overridden.as_deref(),
            None if matches!(
                check.decision(),
                nodedb_types::WriteGateDecision::Evaluate(_)
            ) =>
            {
                let stored = match &durable {
                    Some(cached) => cached,
                    None => durable.insert(edge_store.get_edge_with_id(
                        coll_key.0.as_u64(),
                        coll_key.1,
                        collection,
                        &key.1,
                        &key.2,
                        &key.3,
                        &key.4,
                    )?),
                };
                stored.as_deref()
            }
            None => None,
        };
        crate::data::executor::handlers::rls_write_gate::admit_edge_properties(
            check,
            props,
            coll_key.1.as_u64(),
            collection,
            crs,
        )?;
    }
    Ok(())
}

/// The redo `Put` of one staged edge.
fn edge_put_record(
    collection: &str,
    (src, label, dst, edge_id): (String, String, String, String),
    properties: Vec<u8>,
    valid: EdgeValidTime,
    edge_states: &BTreeMap<EdgeIdentityKey, EdgeResolveState>,
    ordinals: &EdgeOrdinals<'_>,
) -> crate::Result<RedoSubRecord> {
    let identity_key = edge_identity_key(collection, &src, &label, &dst, &edge_id);
    let (src_surrogate, dst_surrogate) = bound_endpoints(edge_states, &identity_key, "put")?;
    let stamp = ordinals.for_edge(collection, &src, &label, &dst, &edge_id)?;
    let payload = zerompk::to_msgpack_vec(&crate::wal::EdgePutRedo {
        collection: collection.to_string(),
        src_id: src,
        label,
        dst_id: dst,
        edge_id,
        properties,
        src_surrogate,
        dst_surrogate,
        system_from: Some(stamp.system_from),
        applied: (stamp.applied != stamp.system_from).then_some(stamp.applied),
        valid_from_ms: valid.valid_from_ms,
        valid_until_ms: valid.valid_until_ms,
    })
    .map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("graph resolve edge put: {e}"),
    })?;
    Ok(RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    })
}

/// The redo `Delete` of one staged edge tombstone.
fn edge_delete_record(
    collection: &str,
    (src, label, dst, edge_id): (String, String, String, String),
    edge_states: &BTreeMap<EdgeIdentityKey, EdgeResolveState>,
    ordinals: &EdgeOrdinals<'_>,
) -> crate::Result<RedoSubRecord> {
    let identity_key = edge_identity_key(collection, &src, &label, &dst, &edge_id);
    let (src_surrogate, dst_surrogate) = bound_endpoints(edge_states, &identity_key, "delete")?;
    let stamp = ordinals.for_edge(collection, &src, &label, &dst, &edge_id)?;
    let payload = zerompk::to_msgpack_vec(&crate::wal::EdgeDeleteRedo {
        collection: collection.to_string(),
        src_id: src,
        label,
        dst_id: dst,
        edge_id,
        src_surrogate,
        dst_surrogate,
        system_from: Some(stamp.system_from),
        applied: (stamp.applied != stamp.system_from).then_some(stamp.applied),
    })
    .map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("graph resolve edge delete: {e}"),
    })?;
    Ok(RedoSubRecord {
        record_type: RecordType::Delete as u32,
        payload,
    })
}

/// The bound `(src, dst)` surrogate pair of a staged edge. Refuses an edge the
/// plan nodes named no pair for, and a pair holding `Surrogate::ZERO`.
fn bound_endpoints(
    edge_states: &BTreeMap<EdgeIdentityKey, EdgeResolveState>,
    identity_key: &EdgeIdentityKey,
    verb: &str,
) -> crate::Result<(u32, u32)> {
    let unbound = || {
        let (collection, src, label, dst, edge_id) = identity_key;
        crate::Error::Internal {
            detail: format!(
                "graph resolve: staged edge {verb} '{collection}'/'{src}'-'{label}'->'{dst}' \
                 (id='{edge_id}') has no bound endpoint surrogates"
            ),
        }
    };
    let (src, dst) = edge_states
        .get(identity_key)
        .and_then(|s| s.surrogates)
        .ok_or_else(unbound)?;
    let zero = nodedb_types::Surrogate::ZERO.as_u32();
    if src == zero || dst == zero {
        return Err(unbound());
    }
    Ok((src, dst))
}

/// Append the redo sub-records for every staged node-label delta in
/// `overlay` under `label_coll_key`, in the overlay's encoded node-id order.
/// The walk holds no delta it has passed.
/// `added`/`removed` are disjoint by construction. Each `HashSet` is sorted
/// into a `Vec` first, so replicas produce byte-identical payloads. Every
/// sub-record of a node carries `ordinal_of(node)` as its `system_from`, so
/// every replica writes the node's label version at the same ordinal.
pub(super) fn serialize_node_label_deltas(
    overlay: &GraphTxnOverlay,
    label_coll_key: &GraphCollKey,
    ordinal_of: impl Fn(&str) -> crate::Result<i64>,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    for item in overlay.staged_node_label_deltas_for_collection(label_coll_key) {
        let (node_id, delta) = item?;
        let system_from = Some(ordinal_of(&node_id)?);
        let parts = [
            (RecordType::GraphNodeLabelSet, &delta.added),
            (RecordType::GraphNodeLabelRemove, &delta.removed),
        ];
        for (record_type, labels) in parts {
            if labels.is_empty() {
                continue;
            }
            let payload = NodeLabelRedo {
                node_id: node_id.clone(),
                labels: sorted_labels(labels),
                system_from,
                exact: false,
            }
            .encode()?;
            ops.push(RedoSubRecord {
                record_type: record_type as u32,
                payload,
            });
        }
    }
    Ok(())
}

/// The ordinal a transaction at `txn` stamps on `node`'s label version: `txn`,
/// raised one above the node's newest stored version when that one is at or
/// above it (a restored version from a clock that ran ahead). The node's
/// version then sorts after every earlier write of its labels.
pub(super) fn label_ordinal(
    store: &crate::engine::graph::edge_store::EdgeStore,
    database_id: crate::types::DatabaseId,
    tenant_id: crate::types::TenantId,
    node: &str,
    txn: i64,
) -> crate::Result<i64> {
    Ok(
        match store.newest_node_label_ordinal(database_id, tenant_id, node)? {
            Some(newest) if newest >= txn => newest.saturating_add(1),
            _ => txn,
        },
    )
}

/// Sort a staged label `HashSet` into a deterministic `Vec` before encoding.
fn sorted_labels(labels: &std::collections::HashSet<String>) -> Vec<String> {
    let mut sorted: Vec<String> = labels.iter().cloned().collect();
    sorted.sort();
    sorted
}

/// Classify a Graph op for transaction resolve: collect a staged edge
/// write's collection, collect edge-put/delete endpoint surrogates, staged
/// properties, and delete write-policy checks into `edge_states`, skip
/// read-only ops, and skip node-label ops.
pub(super) fn classify_graph_op(
    op: &GraphOp,
    collections: &mut BTreeSet<String>,
    edge_states: &mut BTreeMap<EdgeIdentityKey, EdgeResolveState>,
) -> crate::Result<()> {
    match op {
        GraphOp::EdgePut {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            properties,
            src_surrogate,
            dst_surrogate,
            ..
        } => {
            collections.insert(collection.to_string());
            let key = edge_identity_key(collection.as_str(), src_id, label, dst_id, edge_id);
            edge_states.entry(key).or_default().record_put(
                *src_surrogate,
                *dst_surrogate,
                properties,
            );
            Ok(())
        }
        GraphOp::EdgePutBatch { edges } => {
            for edge in edges {
                collections.insert(edge.collection.to_string());
                let key = edge_identity_key(
                    edge.collection.as_str(),
                    &edge.src_id,
                    &edge.label,
                    &edge.dst_id,
                    &edge.edge_id,
                );
                edge_states.entry(key).or_default().record_put(
                    edge.src_surrogate,
                    edge.dst_surrogate,
                    &edge.properties,
                );
            }
            Ok(())
        }
        GraphOp::EdgeDelete {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            src_surrogate,
            dst_surrogate,
            rls_write_check,
        } => {
            collections.insert(collection.to_string());
            let key = edge_identity_key(collection.as_str(), src_id, label, dst_id, edge_id);
            edge_states.entry(key).or_default().record_delete(
                *src_surrogate,
                *dst_surrogate,
                rls_write_check.clone(),
            );
            Ok(())
        }
        GraphOp::EdgeDeleteBatch { edges } => {
            let batch_check = nodedb_types::RlsWriteCheck::decided_earlier_in_request();
            for edge in edges {
                collections.insert(edge.collection.to_string());
                let key = edge_identity_key(
                    edge.collection.as_str(),
                    &edge.src_id,
                    &edge.label,
                    &edge.dst_id,
                    &edge.edge_id,
                );
                edge_states.entry(key).or_default().record_delete(
                    edge.src_surrogate,
                    edge.dst_surrogate,
                    batch_check.clone(),
                );
            }
            Ok(())
        }

        // Read-only families: traversal, pattern matching, algorithms, and
        // stats carry no persisted post-image. Nor does the resolve pass.
        GraphOp::ResolveEdgeDelete(_)
        | GraphOp::Hop { .. }
        | GraphOp::Neighbors { .. }
        | GraphOp::NeighborsMulti { .. }
        | GraphOp::Path { .. }
        | GraphOp::Subgraph { .. }
        | GraphOp::RagFusion { .. }
        | GraphOp::Algo { .. }
        | GraphOp::Match { .. }
        | GraphOp::MatchContinuation { .. }
        | GraphOp::MatchVarLenResume { .. }
        | GraphOp::BspSuperstep(_)
        | GraphOp::WccSuperstep(_)
        | GraphOp::TemporalNeighbors { .. }
        | GraphOp::Stats { .. }
        | GraphOp::NodePresenceRead { .. } => Ok(()),

        // Node-label deltas live under the fixed sentinel key, not a
        // per-collection post-image — nothing to collect here.
        GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. } => Ok(()),

        // A guard writes nothing. A Calvin transaction checks it when it
        // stages, and a session COMMIT checks it before its resolve
        // (`session_guards_hold`).
        GraphOp::NodeEdgeGuard { .. } | GraphOp::NodePresenceGuard { .. } => Ok(()),

        // Stages nothing: `serialize_truncated_edges` writes the share's cut.
        GraphOp::TruncateEdges { .. } => Ok(()),
    }
}

impl CoreLoop {
    /// Append one cut sub-record per TRUNCATE share among `plans`, at the
    /// Calvin transaction's ordinal.
    ///
    /// The cut reads no stored edge: every read hides the collection's
    /// versions applied below it. Its effect is the same whatever this core
    /// applied before or after it, so a core that holds several vShards, or
    /// both homes of an edge, reaches the state every other replica does.
    /// Every share of one TRUNCATE records the same cut.
    pub(super) fn serialize_truncated_edges(
        &self,
        plans: &[PhysicalPlan],
        ops: &mut dyn OpSink,
    ) -> crate::Result<()> {
        for plan in plans {
            let PhysicalPlan::Graph(GraphOp::TruncateEdges { collection, .. }) = plan else {
                continue;
            };
            self.emit_truncated_edge_cut(collection.as_str(), ops)?;
        }
        Ok(())
    }

    /// Append one cut sub-record for a graph `TruncateEdges` share.
    pub(super) fn emit_truncated_edge_cut(
        &self,
        collection: &str,
        ops: &mut dyn OpSink,
    ) -> crate::Result<()> {
        let cut = self
            .apply_scope
            .calvin_txn_ordinal
            .ok_or_else(|| crate::Error::Internal {
                detail: "a TRUNCATE edge share resolved outside a Calvin transaction".into(),
            })?;
        let payload = zerompk::to_msgpack_vec(&crate::wal::EdgeCutRedo {
            collection: collection.to_string(),
            cut,
        })
        .map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("graph resolve truncate cut: {e}"),
        })?;
        ops.push(RedoSubRecord {
            record_type: RecordType::GraphEdgeCut as u32,
            payload,
        });
        Ok(())
    }
}

/// Whether `plan` writes node labels, which stage into the graph overlay
/// under its fixed label key.
pub(super) fn is_label_write(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Graph(GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. })
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};
    use crate::types::{DatabaseId, TenantId};
    use nodedb_types::Surrogate;

    const DB: u64 = 0;
    const TID: u64 = 1;

    fn coll_key(coll: &str) -> GraphCollKey {
        (DatabaseId::new(DB), TenantId::new(TID), coll.to_string())
    }

    fn test_edge_store() -> (EdgeStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = EdgeStore::open(&dir.path().join("edges")).expect("edge store");
        (store, dir)
    }

    fn put_state(src: u32, dst: u32) -> EdgeResolveState {
        EdgeResolveState {
            surrogates: Some((src, dst)),
            ..Default::default()
        }
    }

    fn delete_state(
        src: u32,
        dst: u32,
        check: nodedb_types::RlsWriteCheck,
        staged_override: Option<Option<Vec<u8>>>,
    ) -> EdgeResolveState {
        EdgeResolveState {
            surrogates: Some((src, dst)),
            staged_properties: Some(None),
            delete_checks: vec![(check, staged_override)],
        }
    }

    #[test]
    fn edge_put_emits_timestamped_tuple_with_surrogates() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", vec![1, 2, 3])
            .unwrap();

        let mut states = BTreeMap::new();
        states.insert(
            edge_identity_key("g", "a", "knows", "b", ""),
            put_state(10, 20),
        );

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        )
        .expect("serialize edge put");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::Put as u32);

        let decoded = zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&ops[0].payload)
            .expect("decode edge put redo");
        assert_eq!(decoded.collection, "g");
        assert_eq!(decoded.src_id, "a");
        assert_eq!(decoded.label, "knows");
        assert_eq!(decoded.dst_id, "b");
        assert_eq!(decoded.properties, vec![1, 2, 3]);
        assert_eq!(decoded.src_surrogate, 10);
        assert_eq!(decoded.dst_surrogate, 20);
        assert_eq!(decoded.system_from, Some(123));
    }

    #[test]
    fn edge_put_without_bound_surrogates_is_typed_error() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "a", "knows", "b", vec![])
            .unwrap();

        let states = BTreeMap::new();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        let result = serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        );
        assert!(
            result.is_err(),
            "a staged put with no matching plan-carried surrogates must error, not invent one"
        );
    }

    #[test]
    fn edge_delete_emits_timestamped_redo() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();

        let mut states = BTreeMap::new();
        states.insert(
            edge_identity_key("g", "a", "knows", "b", ""),
            delete_state(10, 20, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
        );
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        )
        .expect("serialize edge delete");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::Delete as u32);

        let decoded = zerompk::from_msgpack::<crate::wal::EdgeDeleteRedo>(&ops[0].payload)
            .expect("decode edge delete redo");
        assert_eq!(decoded.collection, "g");
        assert_eq!(decoded.src_id, "a");
        assert_eq!(decoded.label, "knows");
        assert_eq!(decoded.dst_id, "b");
        assert_eq!(decoded.src_surrogate, 10);
        assert_eq!(decoded.dst_surrogate, 20);
        assert_eq!(
            decoded.system_from,
            Some(123),
            "delete must carry the frozen system-time ordinal for deterministic replay"
        );
    }

    /// A staged delete whose plan named no pair, or an unbound one, is refused.
    #[test]
    fn edge_delete_without_bound_surrogates_is_typed_error() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();
        let key = edge_identity_key("g", "a", "knows", "b", "");
        for states in [
            BTreeMap::from([(
                key.clone(),
                delete_state(0, 20, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
            )]),
            BTreeMap::from([(
                key,
                delete_state(10, 0, nodedb_types::RlsWriteCheck::NoPolicyApplies, None),
            )]),
        ] {
            let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
            let result = serialize_graph_collection(
                &overlay,
                &coll_key("g"),
                "g",
                &states,
                &store,
                &crs,
                &EdgeOrdinals::fixed(123),
                &mut ops,
            );
            assert!(result.is_err(), "an unbound staged delete must be refused");
        }
    }

    #[test]
    fn entries_emit_in_deterministic_edge_identity_order() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_put(coll_key("g"), "c", "l", "z", vec![])
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "a", "l", "x", vec![])
            .unwrap();
        overlay
            .stage_edge_put(coll_key("g"), "b", "l", "y", vec![])
            .unwrap();

        let mut states = BTreeMap::new();
        for (s, d) in [("a", "x"), ("b", "y"), ("c", "z")] {
            states.insert(edge_identity_key("g", s, "l", d, ""), put_state(1, 2));
        }

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        )
        .expect("serialize");
        let srcs: Vec<String> = ops
            .iter()
            .map(|op| {
                zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&op.payload)
                    .expect("decode")
                    .src_id
            })
            .collect();
        assert_eq!(srcs, vec!["a", "b", "c"], "src-id ascending order");
    }

    fn owner_check(owner: &str) -> nodedb_types::RlsWriteCheck {
        let filter = crate::bridge::scan_filter::ScanFilter {
            field: "owner".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String(owner.into()),
            clauses: Vec::new(),
            expr: None,
        };
        nodedb_types::RlsWriteCheck::from_injected(
            zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter"),
        )
    }

    fn edge_props(owner: &str) -> Vec<u8> {
        nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({ "owner": owner }))
            .expect("encode edge props")
    }

    #[test]
    fn commit_resolve_enforces_edge_delete_rls_and_fails_closed() {
        let (store, _dir) = test_edge_store();
        let crs = nodedb_crs::CrsContext::builtin_only();
        store
            .put_edge_versioned(
                EdgeRef::new(
                    DatabaseId::new(DB),
                    TenantId::new(TID),
                    "g",
                    "a",
                    "knows",
                    "b",
                ),
                &edge_props("bob"),
                1,
                0,
                i64::MAX,
            )
            .expect("seed bob durable edge");

        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_edge_delete(coll_key("g"), "a", "knows", "b")
            .unwrap();

        // Wrong owner in durable edge_store must refuse at commit resolve.
        let mut states = BTreeMap::new();
        let mut colls = BTreeSet::new();
        classify_graph_op(
            &GraphOp::EdgeDelete {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g"),
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                edge_id: String::new(),
                src_surrogate: Surrogate::new(10),
                dst_surrogate: Surrogate::new(20),
                rls_write_check: owner_check("alice"),
            },
            &mut colls,
            &mut states,
        )
        .expect("classify");
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        let denied = serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        );
        assert!(
            matches!(denied, Err(crate::Error::RejectedAuthz { .. })),
            "{denied:?}"
        );
        assert!(ops.is_empty());

        // Tombstone with no recorded delete check must fail closed.
        let no_check_states = BTreeMap::from([(
            edge_identity_key("g", "a", "knows", "b", ""),
            put_state(10, 20),
        )]);
        let missing = serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &no_check_states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        );
        assert!(
            matches!(missing, Err(crate::Error::Internal { .. })),
            "{missing:?}"
        );

        // PendingInjection must fail closed.
        let mut pending_states = BTreeMap::new();
        classify_graph_op(
            &GraphOp::EdgeDelete {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g"),
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                edge_id: String::new(),
                src_surrogate: Surrogate::new(10),
                dst_surrogate: Surrogate::new(20),
                rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            },
            &mut colls,
            &mut pending_states,
        )
        .expect("classify");
        assert!(matches!(
            serialize_graph_collection(
                &overlay,
                &coll_key("g"),
                "g",
                &pending_states,
                &store,
                &crs,
                &EdgeOrdinals::fixed(123),
                &mut ops,
            ),
            Err(crate::Error::Internal { .. })
        ));

        // Put(alice) then Delete(alice) in same txn succeeds using staged properties.
        let mut staged_states = BTreeMap::new();
        let coll = nodedb_types::QualifiedCollection::new(DatabaseId::new(DB), "g");
        classify_graph_op(
            &GraphOp::EdgePut {
                collection: coll.clone(),
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                edge_id: String::new(),
                properties: edge_props("alice"),
                src_surrogate: Surrogate::new(10),
                dst_surrogate: Surrogate::new(20),
                valid_from_ms: None,
                valid_until_ms: None,
            },
            &mut colls,
            &mut staged_states,
        )
        .expect("classify put");
        classify_graph_op(
            &GraphOp::EdgeDelete {
                collection: coll,
                src_id: "a".into(),
                label: "knows".into(),
                dst_id: "b".into(),
                edge_id: String::new(),
                src_surrogate: Surrogate::new(10),
                dst_surrogate: Surrogate::new(20),
                rls_write_check: owner_check("alice"),
            },
            &mut colls,
            &mut staged_states,
        )
        .expect("classify del");
        ops.clear();
        serialize_graph_collection(
            &overlay,
            &coll_key("g"),
            "g",
            &staged_states,
            &store,
            &crs,
            &EdgeOrdinals::fixed(123),
            &mut ops,
        )
        .expect("staged alice delete must commit");
        assert_eq!(ops.len(), 1);
    }

    #[test]
    fn node_label_set_emits_graph_node_label_set_subrecord() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_node_labels_set(coll_key("g"), "n1", &["Person".to_string()])
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
            .expect("serialize");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::GraphNodeLabelSet as u32);

        let decoded = NodeLabelRedo::decode(&ops[0].payload).expect("decode");
        assert_eq!(decoded.node_id, "n1");
        assert_eq!(decoded.labels, vec!["Person".to_string()]);
        assert_eq!(
            decoded.system_from,
            Some(123),
            "the sub-record carries the transaction's ordinal"
        );
    }

    #[test]
    fn node_label_remove_emits_graph_node_label_remove_subrecord() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_node_labels_remove(coll_key("g"), "n1", &["Person".to_string()])
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
            .expect("serialize");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::GraphNodeLabelRemove as u32);

        let decoded = NodeLabelRedo::decode(&ops[0].payload).expect("decode");
        assert_eq!(decoded.node_id, "n1");
        assert_eq!(decoded.labels, vec!["Person".to_string()]);
        assert_eq!(decoded.system_from, Some(123));
    }

    #[test]
    fn node_label_added_and_removed_on_same_node_emit_both_subrecords() {
        let mut overlay = GraphTxnOverlay::new();
        overlay
            .stage_node_labels_set(coll_key("g"), "n1", &["Robot".to_string()])
            .unwrap();
        overlay
            .stage_node_labels_remove(coll_key("g"), "n1", &["Person".to_string()])
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
            .expect("serialize");
        assert_eq!(
            ops.len(),
            2,
            "a node with both an added and a removed label emits both sub-records"
        );

        let types: Vec<u32> = ops.iter().map(|op| op.record_type).collect();
        assert!(types.contains(&(RecordType::GraphNodeLabelSet as u32)));
        assert!(types.contains(&(RecordType::GraphNodeLabelRemove as u32)));
    }

    #[test]
    fn node_label_deltas_emit_deterministic_bytes_regardless_of_insertion_order() {
        // Two overlays, same final delta, different HashSet insertion order —
        // the encoded redo sub-record bytes must be byte-identical.
        let mut overlay_a = GraphTxnOverlay::new();
        overlay_a
            .stage_node_labels_set(
                coll_key("g"),
                "n1",
                &["Zeta".to_string(), "Alpha".to_string(), "Mu".to_string()],
            )
            .unwrap();

        let mut overlay_b = GraphTxnOverlay::new();
        overlay_b
            .stage_node_labels_set(
                coll_key("g"),
                "n1",
                &["Mu".to_string(), "Zeta".to_string(), "Alpha".to_string()],
            )
            .unwrap();

        let mut ops_a: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay_a, &coll_key("g"), |_| Ok(123), &mut ops_a)
            .expect("serialize a");
        let mut ops_b: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay_b, &coll_key("g"), |_| Ok(123), &mut ops_b)
            .expect("serialize b");

        assert_eq!(ops_a.len(), 1);
        assert_eq!(
            ops_a[0].payload, ops_b[0].payload,
            "sorted labels must produce byte-identical payloads regardless of \
             HashSet insertion order"
        );
    }

    #[test]
    fn no_staged_labels_emits_nothing() {
        let overlay = GraphTxnOverlay::new();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize_node_label_deltas(&overlay, &coll_key("g"), |_| Ok(123), &mut ops)
            .expect("serialize");
        assert!(ops.is_empty());
    }
}
