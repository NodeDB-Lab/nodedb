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
            precondition: _,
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
#[path = "graph_tests.rs"]
mod tests;
