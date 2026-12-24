// SPDX-License-Identifier: BUSL-1.1

//! `GraphOp` classification.

use nodedb_physical::physical_plan::GraphOp;

use super::kind::PlanKind;

pub(super) fn describe_graph(op: &GraphOp) -> PlanKind {
    match op {
        // Traversals, pattern matches, algorithms and stats all return one
        // row per hit / node / collection.
        GraphOp::Hop { .. }
        | GraphOp::Neighbors { .. }
        | GraphOp::NeighborsMulti { .. }
        | GraphOp::Path { .. }
        | GraphOp::Subgraph { .. }
        | GraphOp::Algo { .. }
        | GraphOp::Match { .. }
        | GraphOp::MatchContinuation { .. }
        | GraphOp::MatchVarLenResume { .. }
        | GraphOp::BspSuperstep(_)
        | GraphOp::WccSuperstep(_)
        | GraphOp::TemporalNeighbors { .. }
        | GraphOp::Stats { .. }
        | GraphOp::NodePresenceRead { .. } => PlanKind::MultiRow,

        GraphOp::RagFusion { .. } => PlanKind::GraphRag,

        GraphOp::EdgePut { .. } | GraphOp::EdgePutBatch { .. } => PlanKind::DmlResult("INSERT"),

        GraphOp::EdgeDelete { .. } | GraphOp::EdgeDeleteBatch { .. } => {
            PlanKind::DmlResult("DELETE")
        }

        // Read-only resolve: the payload is the pre-image the policy was
        // decided against, never a client row.
        GraphOp::ResolveEdgeDelete(_) => PlanKind::Execution,

        GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. } => {
            PlanKind::DmlResult("UPDATE")
        }

        // These ride a document delete or TRUNCATE whose own task names the
        // statement's tag.
        GraphOp::NodeEdgeGuard { .. }
        | GraphOp::NodePresenceGuard { .. }
        | GraphOp::TruncateEdges { .. } => PlanKind::DmlResult("DELETE"),
    }
}
