// SPDX-License-Identifier: BUSL-1.1

//! `VectorOp` and `TextOp` classification.

use nodedb_physical::physical_plan::{TextOp, VectorDirectWriteIntent, VectorOp};

use super::kind::PlanKind;

pub(super) fn describe_vector(op: &VectorOp) -> PlanKind {
    classify_vector(op).0
}

pub(super) fn returning_verb_vector(op: &VectorOp) -> Option<&'static str> {
    classify_vector(op).1
}

fn classify_vector(op: &VectorOp) -> (PlanKind, Option<&'static str>) {
    match op {
        VectorOp::DirectInsert {
            returning: Some(_), ..
        }
        | VectorOp::DirectInsertIfAbsent {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("INSERT")),
        VectorOp::DirectUpsert {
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
        VectorOp::DirectBatchWrite {
            returning: Some(_),
            intent,
            on_conflict_updates,
            ..
        } => {
            let verb = match intent {
                VectorDirectWriteIntent::Insert | VectorDirectWriteIntent::InsertIfAbsent => {
                    "INSERT"
                }
                VectorDirectWriteIntent::Upsert => {
                    if on_conflict_updates.is_empty() {
                        "UPSERT"
                    } else {
                        "INSERT"
                    }
                }
            };
            (PlanKind::ReturningRows, Some(verb))
        }
        VectorOp::DirectUpdate {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("UPDATE")),
        VectorOp::DirectDelete {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("DELETE")),
        // The vector-primary write family: each handler reports its affected
        // row count. An `ON CONFLICT DO UPDATE` upsert reports the verb it
        // applied, exactly as `KvOp::InsertOnConflictUpdate` does.
        VectorOp::DirectInsert { .. } | VectorOp::DirectInsertIfAbsent { .. } => {
            (PlanKind::DmlResult("INSERT"), None)
        }
        VectorOp::DirectUpsert {
            on_conflict_updates,
            ..
        } if !on_conflict_updates.is_empty() => (PlanKind::DmlResultByOp, None),
        VectorOp::DirectUpsert { .. } => (PlanKind::DmlResult("UPSERT"), None),
        // A page tags as its point write of the same intent.
        VectorOp::DirectBatchWrite {
            intent: VectorDirectWriteIntent::Insert | VectorDirectWriteIntent::InsertIfAbsent,
            ..
        } => (PlanKind::DmlResult("INSERT"), None),
        VectorOp::DirectBatchWrite {
            intent: VectorDirectWriteIntent::Upsert,
            on_conflict_updates,
            ..
        } if !on_conflict_updates.is_empty() => (PlanKind::DmlResultByOp, None),
        VectorOp::DirectBatchWrite {
            intent: VectorDirectWriteIntent::Upsert,
            ..
        } => (PlanKind::DmlResult("UPSERT"), None),
        VectorOp::DirectDelete { .. } => (PlanKind::DmlResult("DELETE"), None),
        VectorOp::DirectTruncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),
        VectorOp::DirectUpdate { .. } => (PlanKind::DmlResult("UPDATE"), None),

        // Read-only resolve: payload is the internal mutation list, never a client row.
        VectorOp::ResolveDirectWrite(_)
        // Never reaches this classifier: write-resolve returns the response itself,
        // shaped from the intercepted plan whose `returning` slot decides.
        | VectorOp::ResolvedDirectWrite { .. } => (PlanKind::Execution, None),

        VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. }
        | VectorOp::SparseSearch { .. } => (PlanKind::MultiRow, None),

        // Index-maintenance and config ops: none is a client DML statement,
        // and none carries a row payload. Enumerated explicitly so a future
        // read op can't silently strand its hits.
        VectorOp::Insert { .. }
        | VectorOp::BatchInsert { .. }
        | VectorOp::Delete { .. }
        | VectorOp::DeleteBySurrogate { .. }
        | VectorOp::SetParams { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::QueryStats { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. }
        | VectorOp::SparseInsert { .. }
        | VectorOp::SparseDelete { .. }
        | VectorOp::MultiVectorInsert { .. }
        | VectorOp::MultiVectorDelete { .. } => (PlanKind::Execution, None),
    }
}

pub(super) fn describe_text(op: &TextOp) -> PlanKind {
    match op {
        TextOp::Search { .. }
        | TextOp::PhraseSearch { .. }
        | TextOp::HybridSearch { .. }
        | TextOp::HybridSearchTriple { .. }
        | TextOp::BM25ScoreScan { .. }
        | TextOp::FtsIndexDoc { .. }
        | TextOp::FtsDeleteDoc { .. } => PlanKind::MultiRow,

        // Config write and index rebuild: opaque status.
        TextOp::SetTextConfig { .. } | TextOp::RebuildIndex { .. } => PlanKind::Execution,
    }
}
