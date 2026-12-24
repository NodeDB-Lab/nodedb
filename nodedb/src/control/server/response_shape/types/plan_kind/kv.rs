// SPDX-License-Identifier: BUSL-1.1

//! `KvOp` classification.

use nodedb_physical::physical_plan::{KvBatchIntent, KvOp, SortedIndexRead};

use super::kind::PlanKind;

pub(super) fn describe_kv(op: &KvOp) -> PlanKind {
    classify_kv(op).0
}

pub(super) fn returning_verb_kv(op: &KvOp) -> Option<&'static str> {
    classify_kv(op).1
}

fn classify_kv(op: &KvOp) -> (PlanKind, Option<&'static str>) {
    match op {
        KvOp::Get { .. } | KvOp::FieldGet { .. } => (PlanKind::SingleDocument, None),

        KvOp::Scan { .. } | KvOp::BatchGet { .. } => (PlanKind::MultiRow, None),

        // A write with a projection returns real stored rows and must be
        // decoded and redacted, never passed through unshaped.
        KvOp::Insert {
            returning: Some(_), ..
        }
        | KvOp::InsertIfAbsent {
            returning: Some(_), ..
        }
        | KvOp::InsertOnConflictUpdate {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("INSERT")),
        KvOp::Put {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("UPSERT")),
        KvOp::BatchPut {
            returning: Some(_),
            intent,
            ..
        } => {
            let verb = match intent {
                KvBatchIntent::Upsert
                | KvBatchIntent::UpsertPreserve { .. }
                | KvBatchIntent::CarryAbsoluteExpiry => "UPSERT",
                KvBatchIntent::UpdateIfPresent => "UPDATE",
                KvBatchIntent::Put
                | KvBatchIntent::Insert
                | KvBatchIntent::InsertIfAbsent
                | KvBatchIntent::Merge { .. } => "INSERT",
            };
            (PlanKind::ReturningRows, Some(verb))
        }
        KvOp::FieldSet {
            returning: Some(_), ..
        }
        | KvOp::PredicateUpdate {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("UPDATE")),
        KvOp::Delete {
            returning: Some(_), ..
        }
        | KvOp::PredicateDelete {
            returning: Some(_), ..
        } => (PlanKind::ReturningRows, Some("DELETE")),

        // The SQL `UPSERT` statement, tagged like `DocumentOp::Upsert`.
        KvOp::Put { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Upsert
                | KvBatchIntent::UpsertPreserve { .. }
                | KvBatchIntent::CarryAbsoluteExpiry,
            ..
        } => (PlanKind::DmlResult("UPSERT"), None),

        // `InsertIfAbsent`: `ON CONFLICT DO NOTHING` makes it no-op-capable,
        // so the count must come from the write's response.
        KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Put | KvBatchIntent::Insert | KvBatchIntent::InsertIfAbsent,
            ..
        } => (PlanKind::DmlResult("INSERT"), None),

        // Insert-vs-update is decided by the handler; the payload says which.
        KvOp::InsertOnConflictUpdate { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Merge { .. },
            ..
        } => (PlanKind::DmlResultByOp, None),

        // Reports `{"affected": n}`. `FieldSet` is the keyed UPDATE.
        KvOp::FieldSet { .. }
        | KvOp::PredicateUpdate { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::UpdateIfPresent,
            ..
        } => {
            (PlanKind::DmlResult("UPDATE"), None)
        }

        // Counts the keys removed.
        KvOp::Delete { .. } | KvOp::PredicateDelete { .. } => {
            (PlanKind::DmlResult("DELETE"), None)
        }

        KvOp::Truncate { .. } => (PlanKind::DmlResult("TRUNCATE"), None),

        // One-object payloads: `{"ttl_ms": n}`, `{"rank": n}`, `{"count": n}`,
        // `{"score": ..}`.
        KvOp::GetTtl { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. } => (PlanKind::SingleDocument, None),

        // One row per sorted-index entry.
        KvOp::SortedIndexTopK { .. } | KvOp::SortedIndexRange { .. } => {
            (PlanKind::MultiRow, None)
        }

        // Shaped like the autocommit read it stands for.
        KvOp::SortedIndexTxnRead { read, .. } => {
            let kind = match read {
                SortedIndexRead::Rank { .. }
                | SortedIndexRead::Count
                | SortedIndexRead::Score { .. } => PlanKind::SingleDocument,
                SortedIndexRead::TopK { .. } | SortedIndexRead::Range { .. } => PlanKind::MultiRow,
            };
            (kind, None)
        }

        // TTL metadata mutations: no row count.
        KvOp::Expire { .. }
        | KvOp::Persist { .. }
        // Index DDL.
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        // Function-call results (`KV_INCR(..)` and friends): the payload is a
        // computed value its dispatcher reads directly, not a row count.
        | KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Cas { .. }
        | KvOp::GetSet { .. }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. }
        // Clone materializer payload (`[cursor, entries]`), decoded by its caller.
        | KvOp::MaterializeScan { .. }
        // Read-only resolve: payload is the internal mutation list, never a client row.
        | KvOp::ResolveWrite(_)
        // Never reaches this classifier: write-resolve returns the response itself,
        // shaped from the intercepted plan whose `returning` slot decides.
        | KvOp::ResolvedWrite { .. } => (PlanKind::Execution, None),
    }
}
