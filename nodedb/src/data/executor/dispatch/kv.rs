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
        if let Err(code) = self.refuse_unnamed_raw_body(did, tid, op) {
            return self.kv_pre_exec_error(task, code, sync_target);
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
#[path = "kv_tests.rs"]
mod tests;
