// SPDX-License-Identifier: BUSL-1.1

//! Resolve a RESTORE batch into the redo record of its Calvin transaction.
//!
//! A batch stages nothing. Its resolve appends the rows' sub-records and
//! change events as the backup holds them, and one sub-record per edge
//! version. Each edge version keeps its historical `system_from` and is
//! applied at the RESTORE's cut (`RestoreScope::edge_apply`): a TRUNCATE
//! before the cut leaves it visible, and one after it hides it. A row, KV
//! key or edge the destination holds past its newest backed-up version, at
//! or below the cut, gets that version once more above the destination's
//! (`restore_reassert`).
//!
//! Each restored array's cells resolve to one sub-record that carries every
//! version at its backed-up system time, and the versions that set each
//! coordinate's backed-up state again above the destination's newer ones
//! (`restore_array`).
//!
//! Each restored node's label versions resolve to exact label sets, each at
//! its historical `system_from`. A node whose newest version is not its
//! current label set gets one more exact set, above both that version and the
//! transaction's ordinal.

use nodedb_physical::physical_plan::{
    MetaOp, PhysicalPlan, RestoredEdgeVersion, RestoredNodeLabels, RestoredRedo,
};
use nodedb_wal::record::RecordType;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::DatabaseId;
use crate::wal::{
    EdgeDeleteRedo, EdgePutRedo, NodeLabelRedo, RedoRecord, RedoRowChange, RedoSubRecord,
};

use super::restore_changes::RestoreChanges;
use super::restore_reassert::RestoreScope;
use super::sink::{ChangeSink, OpSink, RedoSink};

impl CoreLoop {
    /// Push the rows, edge versions and node labels of every RESTORE batch
    /// among `plans` into `sink`, with their rows' change events.
    pub(super) fn serialize_restored_batches(
        &self,
        database_id: DatabaseId,
        tid: u64,
        plans: &[PhysicalPlan],
        sink: &mut RedoSink,
    ) -> crate::Result<()> {
        for plan in plans {
            let PhysicalPlan::Meta(MetaOp::RestoreRedo(batch)) = plan else {
                continue;
            };
            self.serialize_restored_batch(database_id, tid, batch, sink)?;
        }
        Ok(())
    }

    /// Push the rows, edge versions, and node labels of one `RestoreRedo` batch.
    pub(super) fn serialize_restored_batch(
        &self,
        database_id: DatabaseId,
        tid: u64,
        batch: &RestoredRedo,
        sink: &mut RedoSink,
    ) -> crate::Result<()> {
        let scope = self.restore_scope(database_id, tid, batch)?;
        let applied = scope.applied;
        let (rows, changes) = self.restored_row_ops(scope, batch)?;
        for row in rows {
            OpSink::push(sink, row);
        }
        for change in changes {
            ChangeSink::push(sink, change);
        }
        let ops: &mut dyn OpSink = &mut *sink;
        for edge in &batch.edges {
            ops.push(restored_edge(edge, scope.edge_apply())?);
        }
        self.reassert_restored_edges(scope, &batch.edges, ops)?;
        for node in &batch.node_labels {
            restored_labels(node, applied, ops)?;
        }
        for cells in &batch.arrays {
            ops.push(self.resolve_restored_array(scope, cells)?);
        }
        Ok(())
    }
}

impl CoreLoop {
    /// The scope a RESTORE batch resolves in: the transaction's ordinal and
    /// the batch's cut.
    pub(super) fn restore_scope(
        &self,
        database_id: DatabaseId,
        tid: u64,
        batch: &RestoredRedo,
    ) -> crate::Result<RestoreScope> {
        let applied =
            self.apply_scope
                .calvin_txn_ordinal
                .ok_or_else(|| crate::Error::Internal {
                    detail: "a RESTORE batch resolved outside a Calvin transaction".into(),
                })?;
        Ok(RestoreScope {
            database_id,
            tid,
            applied,
            cut: batch.restore_cut,
        })
    }

    /// The row sub-records of the RESTORE batch `batch` and their change
    /// events. The resolve writes these rows, and the Calvin stage judges
    /// them at its commit boundary.
    pub(super) fn restored_row_ops(
        &self,
        scope: RestoreScope,
        batch: &RestoredRedo,
    ) -> crate::Result<(Vec<RedoSubRecord>, Vec<RedoRowChange>)> {
        if batch.rows_redo.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let rows = RedoRecord::from_bytes(&batch.rows_redo)?;
        let mut changes = RestoreChanges::default();
        let ops = self.reassert_restored_rows(scope, rows.ops, &mut changes)?;
        let mut row_changes = rows.row_changes;
        row_changes.extend(changes.into_changes());
        Ok((ops, row_changes))
    }
}

/// The sub-record of one restored edge version, applied at `applied`: the
/// RESTORE's cut, or the transaction's ordinal for a re-issue with none. A
/// backup taken on a cluster whose clock ran ahead of this sequence holds
/// versions above that ordinal: each keeps its
/// system time and is applied at the ordinal all the same, so a TRUNCATE
/// compares it by its place in the sequence.
pub(super) fn restored_edge(
    edge: &RestoredEdgeVersion,
    applied: i64,
) -> crate::Result<RedoSubRecord> {
    let applied = (applied != edge.system_from).then_some(applied);
    let encoded = match &edge.properties {
        Some(properties) => zerompk::to_msgpack_vec(&EdgePutRedo {
            collection: edge.collection.clone(),
            src_id: edge.src_id.clone(),
            label: edge.label.clone(),
            dst_id: edge.dst_id.clone(),
            edge_id: edge.edge_id.clone(),
            properties: properties.clone(),
            src_surrogate: edge.src_surrogate,
            dst_surrogate: edge.dst_surrogate,
            system_from: Some(edge.system_from),
            applied,
            valid_from_ms: edge.valid_time.map(|(from, _)| from),
            valid_until_ms: edge.valid_time.map(|(_, until)| until),
        })
        .map(|payload| (RecordType::Put, payload)),
        None => zerompk::to_msgpack_vec(&EdgeDeleteRedo {
            collection: edge.collection.clone(),
            src_id: edge.src_id.clone(),
            label: edge.label.clone(),
            dst_id: edge.dst_id.clone(),
            edge_id: edge.edge_id.clone(),
            src_surrogate: edge.src_surrogate,
            dst_surrogate: edge.dst_surrogate,
            system_from: Some(edge.system_from),
            applied,
        })
        .map(|payload| (RecordType::Delete, payload)),
    };
    let (record_type, payload) = encoded.map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("restored edge version of '{}': {e}", edge.collection),
    })?;
    Ok(RedoSubRecord {
        record_type: record_type as u32,
        payload,
    })
}

/// The exact label sets of one restored node: each version at its system
/// time, then the current label set when the newest version is not it.
fn restored_labels(
    node: &RestoredNodeLabels,
    applied: i64,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    let exact = |labels: &[String], system_from: i64| -> crate::Result<RedoSubRecord> {
        let payload = NodeLabelRedo {
            node_id: node.node_id.clone(),
            labels: sorted_set(labels),
            system_from: Some(system_from),
            exact: true,
        }
        .encode()?;
        Ok(RedoSubRecord {
            record_type: RecordType::GraphNodeLabelSet as u32,
            payload,
        })
    };
    for (system_from, labels) in &node.versions {
        ops.push(exact(labels, *system_from)?);
    }
    let current = sorted_set(&node.current);
    let newest = node.versions.last();
    let ends_current = match newest {
        Some((_, labels)) => sorted_set(labels) == current,
        None => current.is_empty(),
    };
    if !ends_current {
        let above = newest.map_or(applied, |(system_from, _)| {
            applied.max(system_from.saturating_add(1))
        });
        ops.push(exact(&node.current, above)?);
    }
    Ok(())
}

/// `labels` sorted, each once.
fn sorted_set(labels: &[String]) -> Vec<String> {
    let mut sorted = labels.to_vec();
    sorted.sort();
    sorted.dedup();
    sorted
}

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
