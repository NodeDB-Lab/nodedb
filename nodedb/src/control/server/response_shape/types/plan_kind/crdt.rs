// SPDX-License-Identifier: BUSL-1.1

//! `CrdtOp` classification.

use nodedb_physical::physical_plan::CrdtOp;

use super::kind::PlanKind;

pub(super) fn describe_crdt(op: &CrdtOp) -> PlanKind {
    classify_crdt(op).0
}

pub(super) fn returning_verb_crdt(op: &CrdtOp) -> Option<&'static str> {
    classify_crdt(op).1
}

fn classify_crdt(op: &CrdtOp) -> (PlanKind, Option<&'static str>) {
    match op {
        CrdtOp::DocUpsert {
            returning: Some(_),
            verb,
            ..
        } => (PlanKind::ReturningRows, Some(verb.command_tag())),
        CrdtOp::DocDelete {
            returning: Some(_), ..
        }
        | CrdtOp::DocDeleteMany {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("DELETE")),

        // INSERT, UPSERT and UPDATE all lower to `DocUpsert`; the verb the
        // statement used decides the tag.
        CrdtOp::DocUpsert { verb, .. } => (PlanKind::DmlResult(verb.command_tag()), None),

        // A CRDT delete can legitimately remove nothing, so its count must render
        // as a DML count from the write's own response, not a document-shaped read.
        CrdtOp::DocDelete { .. } | CrdtOp::DocDeleteMany { .. } => {
            (PlanKind::DmlResult("DELETE"), None)
        }

        // The same tag a plain document truncate renders.
        CrdtOp::DocTruncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),

        // One document body, or one policy object.
        CrdtOp::Read { .. } | CrdtOp::ReadAtVersion { .. } | CrdtOp::GetPolicy { .. } => {
            (PlanKind::SingleDocument, None)
        }

        // Delta application and snapshot import: sync/replication writes with
        // no row count.
        CrdtOp::Apply { .. }
        | CrdtOp::ApplyAuthenticated { .. }
        | CrdtOp::ImportSnapshot { .. }
        // Constraint and policy DDL.
        | CrdtOp::SetConstraints { .. }
        | CrdtOp::DropConstraints { .. }
        | CrdtOp::SetPolicy { .. }
        // History maintenance.
        | CrdtOp::RestoreToVersion { .. }
        | CrdtOp::CompactAtVersion { .. }
        // Block-list edits: the handler reports no count.
        | CrdtOp::ListInsert { .. }
        | CrdtOp::ListDelete { .. }
        | CrdtOp::ListMove { .. }
        // Internal typed zerompk payloads, decoded by their own dispatcher:
        // the installed constraint set, a version vector, a Loro delta, and
        // the admission caller's `CrdtPreviewResult`.
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. } => (PlanKind::Execution, None),
    }
}
