// SPDX-License-Identifier: BUSL-1.1

//! Grouped decode arm for `ReplicatedWrite` variants that produce
//! `PhysicalPlan::Graph`.
//!
//! Delegated from `decode/entry.rs`'s single grouped match arm. `write` is
//! guaranteed by the caller to already be one of these variants — see
//! `entry_document::decode_arm` for the trailing-arm contract.

use super::super::types::ReplicatedWrite;
use super::graph;
use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;

/// The edge or label write `write` carries, rebuilt as a plan, or `None`
/// for any other write. Every edge and label write runs as a Calvin
/// transaction (`planner::calvin::graph_sequencing`), so the propose seams
/// hand it there. `database_id` is the database the entry carries.
pub fn sequenced_graph_write_plan(
    database_id: DatabaseId,
    write: &ReplicatedWrite,
) -> crate::Result<Option<PhysicalPlan>> {
    if matches!(
        write,
        ReplicatedWrite::EdgePut { .. }
            | ReplicatedWrite::EdgeDelete { .. }
            | ReplicatedWrite::EdgePutBatch { .. }
            | ReplicatedWrite::EdgeDeleteBatch { .. }
            | ReplicatedWrite::SetNodeLabels { .. }
            | ReplicatedWrite::RemoveNodeLabels { .. }
    ) {
        decode_arm(database_id, write).map(Some)
    } else {
        Ok(None)
    }
}

pub(super) fn decode_arm(
    database_id: DatabaseId,
    write: &ReplicatedWrite,
) -> crate::Result<PhysicalPlan> {
    match write {
        ReplicatedWrite::EdgePut {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            properties,
            src_surrogate,
            dst_surrogate,
            valid_from_ms,
            valid_until_ms,
        } => graph::edge_put(
            database_id,
            graph::EdgePutFields {
                collection,
                src_id,
                label,
                dst_id,
                edge_id,
                properties,
                src_surrogate: *src_surrogate,
                dst_surrogate: *dst_surrogate,
                valid_from_ms: *valid_from_ms,
                valid_until_ms: *valid_until_ms,
            },
        ),
        ReplicatedWrite::EdgeDelete {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            src_surrogate,
            dst_surrogate,
            precondition,
        } => graph::edge_delete(
            database_id,
            graph::EdgeDeleteFields {
                collection,
                src_id,
                label,
                dst_id,
                edge_id,
                src_surrogate: *src_surrogate,
                dst_surrogate: *dst_surrogate,
                precondition,
            },
        ),
        ReplicatedWrite::SetNodeLabels { node_id, labels } => {
            Ok(graph::set_node_labels(node_id, labels))
        }
        ReplicatedWrite::RemoveNodeLabels { node_id, labels } => {
            Ok(graph::remove_node_labels(node_id, labels))
        }
        ReplicatedWrite::EdgePutBatch { edges } => graph::edge_put_batch(database_id, edges),
        ReplicatedWrite::EdgeDeleteBatch { edges } => graph::edge_delete_batch(database_id, edges),
        _ => Err(crate::Error::Internal {
            detail: "entry_graph::decode_arm called with a non-Graph ReplicatedWrite variant \
                (dispatch bug in decode/entry.rs's grouped Graph match arm)"
                .into(),
        }),
    }
}
