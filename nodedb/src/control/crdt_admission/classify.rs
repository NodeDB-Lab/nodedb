// SPDX-License-Identifier: BUSL-1.1

//! Which CRDT operations move a document's Loro frontier.

use nodedb_physical::physical_plan::CrdtOp;

/// Whether an operation changes the Loro frontier and must serialize with an
/// admission preview when it is dispatched to this node's cores without a
/// proposal.
pub fn changes_crdt_frontier(op: &CrdtOp) -> bool {
    match op {
        CrdtOp::Apply { .. }
        | CrdtOp::ApplyAuthenticated { .. }
        | CrdtOp::ImportSnapshot { .. }
        | CrdtOp::ListInsert { .. }
        | CrdtOp::ListDelete { .. }
        | CrdtOp::ListMove { .. }
        | CrdtOp::DocUpsert { .. }
        | CrdtOp::DocDelete { .. }
        | CrdtOp::DocDeleteMany { .. }
        | CrdtOp::DocTruncate { .. }
        | CrdtOp::RestoreToVersion { .. } => true,
        CrdtOp::Read { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. }
        | CrdtOp::CompactAtVersion { .. }
        | CrdtOp::SetConstraints { .. }
        | CrdtOp::DropConstraints { .. }
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::SetPolicy { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::ReadAtVersion { .. } => false,
    }
}

#[cfg(test)]
#[path = "classify_tests.rs"]
mod tests;
