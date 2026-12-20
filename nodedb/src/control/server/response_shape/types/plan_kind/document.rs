// SPDX-License-Identifier: BUSL-1.1

//! `DocumentOp` classification.

use nodedb_physical::physical_plan::DocumentOp;

use super::kind::PlanKind;

pub(super) fn describe_document(op: &DocumentOp) -> PlanKind {
    classify_document(op).0
}

pub(super) fn returning_verb_document(op: &DocumentOp) -> Option<&'static str> {
    classify_document(op).1
}

fn classify_document(op: &DocumentOp) -> (PlanKind, Option<&'static str>) {
    match op {
        DocumentOp::PointGet { .. } => (PlanKind::SingleDocument, None),

        DocumentOp::RangeScan { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::IndexedFetch { .. } => (PlanKind::MultiRow, None),

        // A write with a projection returns real stored rows and must be
        // decoded and redacted, never passed through unshaped.
        DocumentOp::PointPut {
            returning: Some(_), ..
        }
        | DocumentOp::PointInsert {
            returning: Some(_), ..
        }
        | DocumentOp::BatchInsert {
            returning: Some(_), ..
        }
        | DocumentOp::InsertSelect {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("INSERT")),

        DocumentOp::PointUpdate {
            returning: Some(_), ..
        }
        | DocumentOp::BulkUpdate {
            returning: Some(_), ..
        }
        | DocumentOp::UpdateFromJoin {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("UPDATE")),

        DocumentOp::PointDelete {
            returning: Some(_), ..
        }
        | DocumentOp::BulkDelete {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("DELETE")),

        DocumentOp::Merge {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("MERGE")),

        DocumentOp::Upsert {
            returning: Some(_),
            on_conflict_updates,
            ..
        }
        | DocumentOp::BatchUpsert {
            returning: Some(_),
            on_conflict_updates,
            ..
        } => {
            let verb = if on_conflict_updates.is_empty() {
                "UPSERT"
            } else {
                "INSERT"
            };
            (PlanKind::ReturningRows, Some(verb))
        }

        // `PointInsert`: `ON CONFLICT DO NOTHING` makes it no-op-capable, so
        // the count must come from the write's response.
        DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::InsertSelect { .. } => (PlanKind::DmlResult("INSERT"), None),

        DocumentOp::PointUpdate { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::UpdateFromJoin { .. } => (PlanKind::DmlResult("UPDATE"), None),

        DocumentOp::PointDelete { .. } | DocumentOp::BulkDelete { .. } => {
            (PlanKind::DmlResult("DELETE"), None)
        }

        // Postgres tags a plain MERGE `MERGE <rows-affected>`, matching the staged path.
        DocumentOp::Merge { .. } => (PlanKind::DmlResult("MERGE"), None),

        DocumentOp::Truncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),

        DocumentOp::Upsert { .. } | DocumentOp::BatchUpsert { .. } => {
            (PlanKind::DmlResult("UPSERT"), None)
        }

        // Index DDL and catalog maintenance: no row payload, no row count.
        DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        // Clone materializer payload (`[cursor, entries]`), decoded by its caller.
        | DocumentOp::MaterializeScan { .. }
        // Read-only resolve: payload is the internal classification tuple, never a client row.
        | DocumentOp::ResolveWrite(_)
        // A derived balance write answers no client — reports an affected count only.
        | DocumentOp::ApplyBalanceDelta { .. }
        // Never reaches this classifier: write-resolve returns the response itself,
        // shaped from the intercepted plan whose `returning` slot decides.
        | DocumentOp::ResolvedWrite { .. } => (PlanKind::Execution, None),
    }
}
