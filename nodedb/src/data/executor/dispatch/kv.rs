// SPDX-License-Identifier: BUSL-1.1

//! Dispatch for KvOp variants: engine pressure check, refusal of an unbound
//! row write, declared-column re-typing of incoming row bodies, then
//! delegation to execute_kv inside one KV apply scope.

use crate::bridge::envelope::{Admission, ErrorCode, Response};
use nodedb_physical::physical_plan::{KvOp, KvResolvedMutation};
use nodedb_types::sync::wire::SyncProvenance;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

fn kv_sync_target(op: &KvOp) -> Option<(&str, &SyncProvenance)> {
    match op {
        KvOp::Put {
            collection,
            provenance: Some(prov),
            ..
        }
        | KvOp::Delete {
            collection,
            provenance: Some(prov),
            ..
        } => Some((collection.as_str(), prov)),
        _ => None,
    }
}

impl CoreLoop {
    pub(super) fn dispatch_kv(
        &mut self,
        task: &ExecutionTask,
        did: u64,
        tid: u64,
        op: &KvOp,
    ) -> Response {
        let is_kv_write = match op {
            KvOp::Put { .. }
            | KvOp::Insert { .. }
            | KvOp::InsertIfAbsent { .. }
            | KvOp::InsertOnConflictUpdate { .. }
            | KvOp::BatchPut { .. }
            | KvOp::FieldSet { .. }
            | KvOp::Incr { .. }
            | KvOp::IncrFloat { .. }
            | KvOp::Cas { .. }
            | KvOp::GetSet { .. }
            | KvOp::Transfer { .. }
            | KvOp::TransferItem { .. }
            | KvOp::PredicateUpdate { .. } => true,
            KvOp::ResolvedWrite { mutations, .. } => mutations.iter().any(|m| {
                matches!(
                    m,
                    KvResolvedMutation::Put { .. } | KvResolvedMutation::Rewrite { .. }
                )
            }),
            KvOp::Delete { .. }
            | KvOp::PredicateDelete { .. }
            | KvOp::Truncate { .. }
            | KvOp::Expire { .. }
            | KvOp::Persist { .. }
            | KvOp::DropIndex { .. }
            | KvOp::DropSortedIndex { .. }
            | KvOp::RegisterIndex { .. }
            | KvOp::RegisterSortedIndex { .. }
            | KvOp::Get { .. }
            | KvOp::Scan { .. }
            | KvOp::GetTtl { .. }
            | KvOp::BatchGet { .. }
            | KvOp::FieldGet { .. }
            | KvOp::SortedIndexRank { .. }
            | KvOp::SortedIndexTopK { .. }
            | KvOp::SortedIndexRange { .. }
            | KvOp::SortedIndexCount { .. }
            | KvOp::SortedIndexScore { .. }
            | KvOp::SortedIndexTxnRead { .. }
            | KvOp::MaterializeScan { .. }
            | KvOp::ResolveWrite(_) => false,
        };
        if matches!(task.request.admission, Admission::Admitted)
            && is_kv_write
            && let Some(r) = self.check_engine_pressure(task, nodedb_mem::EngineId::Kv)
        {
            return r;
        }
        let sync_target = kv_sync_target(op).filter(|(_, prov)| prov.producer_id != 0);
        if let Some((_, prov)) = sync_target
            && let Some(held) = self.kv_sync_hold(task, prov)
        {
            return held;
        }
        if let Some(refusal) =
            crate::data::executor::handlers::kv::unbound::refuse_unbound_kv_write(op)
        {
            return self.kv_pre_exec_error(task, refusal, sync_target);
        }
        // Every row body the op supplies whole holds its declared numeric
        // columns' values before any handler sees it. The op carries the
        // columns its write re-types under.
        let coerced = match self.coerce_kv_op_bodies(op) {
            Ok(coerced) => coerced,
            Err(e) => return self.kv_pre_exec_error(task, ErrorCode::from(e), sync_target),
        };
        // Every write of the op stamps one system-time ordinal, so a read at
        // any cut sees all of its rows or none.
        let apply_ordinal = self.kv_apply_ordinal();
        let scope = self.kv_engine.open_write_scope(apply_ordinal);
        let response = self.execute_kv(task, did, tid, coerced.as_ref().unwrap_or(op));
        self.kv_engine.close_write_scope(scope);
        response
    }

    fn kv_pre_exec_error(
        &mut self,
        task: &ExecutionTask,
        code: ErrorCode,
        sync_target: Option<(&str, &SyncProvenance)>,
    ) -> Response {
        match sync_target {
            Some((collection, prov)) => {
                self.sync_or_error_response(task, code, collection, Some(prov))
            }
            None => self.response_error(task, code),
        }
    }

    /// The ordinal a KV apply scope fixes: the Calvin transaction's, else the
    /// one the write's WAL record carries (the replicated entry's leader
    /// assigned it, or the local append reserved it). `None` lets the scope
    /// draw a fresh ordinal of the shared clock at its first write.
    pub(in crate::data::executor) fn kv_apply_ordinal(&self) -> Option<i64> {
        self.apply_scope
            .calvin_txn_ordinal
            .or(self.apply_scope.replicated_ordinal)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{DeclaredColumn, KvDeclaredColumns, KvOp};
    use nodedb_types::sync::violation::ViolationType;
    use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncOutcome, SyncProvenance};
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate, Value};

    use crate::bridge::envelope::{ErrorCode, Status, SyncHold};
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

    fn prov(producer_id: u64, seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id,
            epoch: 1,
            stream_id: 9,
            seq,
        }
    }

    fn sync_put(n: i64, surrogate: Surrogate, provenance: Option<SyncProvenance>) -> KvOp {
        let col = DeclaredColumn::from_declared("n", "SMALLINT").expect("smallint column");
        let row = Value::Object(std::collections::HashMap::from([
            ("key".into(), Value::String("k".into())),
            ("n".into(), Value::Integer(n)),
        ]));
        KvOp::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cfg"),
            declared_columns: KvDeclaredColumns::Resolved(Arc::new(vec![col])),
            key: b"k".to_vec(),
            value: nodedb_types::value_to_msgpack(&row).expect("encode row"),
            ttl_ms: 0,
            surrogate,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance,
        }
    }

    #[test]
    fn sync_put_holds_duplicates_before_coercion_and_rejects_bad_coercion_terminally() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();

        let bad = sync_put(40_000, Surrogate::new(1), Some(prov(7, 1)));
        let r1 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &bad);
        assert!(
            matches!(
                r1.error_code.as_deref(),
                Some(ErrorCode::SyncRejected {
                    violation: ViolationType::SchemaViolation { .. },
                    applied_seq: 1,
                    ..
                })
            ),
            "{:?}",
            r1.error_code
        );

        let resent_bad = sync_put(40_000, Surrogate::ZERO, Some(prov(7, 1)));
        let r_dup = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &resent_bad);
        assert!(
            matches!(
                r_dup.error_code.as_deref(),
                Some(ErrorCode::SyncNotApplied {
                    hold: SyncHold::Duplicate,
                    applied_seq: 1,
                })
            ),
            "{:?}",
            r_dup.error_code
        );

        let good = sync_put(7, Surrogate::new(2), Some(prov(7, 2)));
        let r2 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &good);
        assert_eq!(r2.status, Status::Ok, "{:?}", r2.error_code);
        let ack: SyncAckResult = zerompk::from_msgpack(&r2.payload).expect("ack");
        assert_eq!(ack.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(ack.applied_seq, 2);

        let unbound = sync_put(7, Surrogate::ZERO, Some(prov(7, 3)));
        let r3 = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &unbound);
        assert!(matches!(
            r3.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                violation: ViolationType::SchemaViolation { .. },
                applied_seq: 3,
                ..
            })
        ));

        let zero_bad = sync_put(40_000, Surrogate::new(3), Some(prov(0, 1)));
        let r_zero = core.dispatch_kv(&task, DatabaseId::DEFAULT.as_u64(), 1, &zero_bad);
        assert!(matches!(
            r_zero.error_code.as_deref(),
            Some(ErrorCode::NumericValueOutOfRange { .. })
        ));
    }
}
