// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for KV predicate `UPDATE ... WHERE <predicate>`
//! (`KvOp::PredicateUpdate`) and `DELETE ... WHERE <predicate>`
//! (`KvOp::PredicateDelete`) inside a transaction. The KV siblings of
//! `stage_bulk_update.rs` / `stage_bulk_delete.rs`.
//!
//! The row set is the live handler's BASE scan at the match's cut
//! ([`CoreLoop::kv_predicate_matches_at`]: the block's snapshot, or the
//! current rows) folded with the transaction's overlay
//! via [`CoreLoop::merge_kv_overlay_into_scan`], so a same-transaction earlier
//! write to a row is observed: tombstoned and truncated rows drop out, staged
//! puts are re-checked against the predicate, and overlay-only rows that match
//! are appended. Each match is then staged exactly as its keyed sibling
//! stages it — a `Put` of the merged post-image for an update, a tombstone
//! for a delete — never written durably here. COMMIT's buffered plan replay
//! remains the sole durable apply.

use nodedb_query::expr::EvalError;
use nodedb_types::RowIdentity;

use super::stage_kv::kv_row_identity;
use crate::bridge::envelope::Response;
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::filter_match::HeldEvalError;
use crate::data::executor::handlers::kv::field_compute::merge_field_updates;
use crate::data::executor::response_codec;
use crate::data::executor::scan_normalize::kv_row_to_doc_with_shape;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

/// Routing identity + payload for one staged `KvOp::PredicateUpdate`.
pub(in crate::data::executor) struct StageKvPredicateUpdateParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    /// Serialized `Vec<ScanFilter>` (MessagePack). Empty matches every row.
    pub filter_bytes: &'a [u8],
    /// Field assignments: `(field_name, UpdateValue)`.
    pub updates: &'a [(String, nodedb_physical::physical_plan::UpdateValue)],
    /// Compiled RLS write policy gating each matched row's staged post-image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// The cut BASE is matched at: `None` for the current rows, `Some` for
    /// the block's snapshot ordinal.
    pub system_as_of: Option<i64>,
    /// The declared columns the plan carries. Each merged row re-types
    /// under them.
    pub declared: &'a [nodedb_physical::physical_plan::DeclaredColumn],
}

/// Routing identity + payload for one staged `KvOp::PredicateDelete`.
pub(in crate::data::executor) struct StageKvPredicateDeleteParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub txn_id: TxnId,
    pub collection: &'a str,
    /// Serialized `Vec<ScanFilter>` (MessagePack). Empty matches every row.
    pub filter_bytes: &'a [u8],
    /// Compiled RLS write policy gating each matched row's removal, decided
    /// against its pre-deletion image.
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// See `StageKvPredicateUpdateParams::system_as_of`.
    pub system_as_of: Option<i64>,
    pub limit: Option<usize>,
}

/// One matched row under BASE ∪ OVERLAY: its key, its overlay identity, the
/// overlay slot the staged entry lands on, an optional remapped WAL surrogate,
/// and the current body.
struct KvStageMatch {
    key: Vec<u8>,
    doc_id: RowIdentity,
    surrogate: u32,
    wal_surrogate: Option<u32>,
    body: Vec<u8>,
}

impl CoreLoop {
    /// Stage a KV predicate `UPDATE` at statement time: resolve the current
    /// BASE ∪ OVERLAY matching set, merge the SET-list into each match, and
    /// record the post-image as a staged `Put`. Replies `{"affected": N}`,
    /// the same shape the autocommit resolve reports.
    pub(in crate::data::executor) fn stage_kv_predicate_update(
        &mut self,
        params: StageKvPredicateUpdateParams<'_>,
    ) -> Response {
        let StageKvPredicateUpdateParams {
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            updates,
            rls_write_check,
            system_as_of,
            declared,
        } = params;
        let did = task.request.database_id;
        let coll_key: (DatabaseId, TenantId, String) =
            (did, TenantId::new(tid), collection.to_string());

        let matched =
            match self.stage_kv_predicate_rows(task, txn_id, &coll_key, filter_bytes, system_as_of)
            {
                Ok(rows) => rows,
                Err(resp) => return resp,
            };

        let crs = self.crs_context();
        let mut affected = 0usize;
        for row in matched {
            let computed = match merge_field_updates(
                collection,
                &row.key,
                Some(row.body.as_slice()),
                updates,
                declared,
                true,
                &crs,
            ) {
                Ok(c) => c,
                Err(e) => return self.response_error(task, e),
            };
            if let Err(e) =
                crate::engine::kv::KvRowTooLarge::check(collection, &row.key, &computed.new_value)
            {
                return self.response_error(task, e);
            }
            // A rejected row fails the statement rather than being skipped:
            // skipping would under-report `affected` while the rest of the
            // predicate's matches were still rewritten.
            if let Err(e) = self.stage_admit_kv_write(
                rls_write_check,
                &computed.new_value,
                &row.doc_id,
                did.as_u64(),
                tid,
                collection,
            ) {
                return self.response_error(task, e);
            }
            if let Err(e) = self.check_kv_constraints(
                did.as_u64(),
                tid,
                collection,
                &computed.new_value,
                &row.key,
            ) {
                return self.response_error(task, e);
            }
            if let Err(e) = self.clear_kv_staged_ttl(txn_id, &coll_key, row.surrogate, &row.doc_id)
            {
                return self.response_error(task, e);
            }
            let staged_res = match row.wal_surrogate {
                Some(wal) => self.txn_overlay_mut(txn_id).insert_put_with_wal_surrogate(
                    coll_key.clone(),
                    row.surrogate,
                    &row.doc_id,
                    computed.new_value,
                    wal,
                ),
                None => self.stage_bulk_put(
                    txn_id,
                    &coll_key,
                    row.surrogate,
                    &row.doc_id,
                    computed.new_value,
                ),
            };
            if let Err(e) = staged_res {
                return self.response_error(task, e);
            }
            affected += 1;
        }
        self.stage_count_response(task, affected)
    }

    /// Stage a KV predicate `DELETE` at statement time: resolve the current
    /// BASE ∪ OVERLAY matching set and tombstone each match. Replies
    /// `{"deleted": N}`, the same key the keyed `execute_kv_delete` the live
    /// predicate delete delegates to reports.
    pub(in crate::data::executor) fn stage_kv_predicate_delete(
        &mut self,
        params: StageKvPredicateDeleteParams<'_>,
    ) -> Response {
        let StageKvPredicateDeleteParams {
            task,
            tid,
            txn_id,
            collection,
            filter_bytes,
            rls_write_check,
            system_as_of,
            limit,
        } = params;
        let did = task.request.database_id;
        let coll_key: (DatabaseId, TenantId, String) =
            (did, TenantId::new(tid), collection.to_string());

        let matched =
            match self.stage_kv_predicate_rows(task, txn_id, &coll_key, filter_bytes, system_as_of)
            {
                Ok(mut rows) => {
                    if let Some(max) = limit {
                        rows.truncate(max);
                    }
                    rows
                }
                Err(resp) => return resp,
            };

        // Gate every matched row on the write policy BEFORE any tombstone is
        // staged, so a rejected row cannot leave the rows ahead of it already
        // hidden from the rest of the transaction. The current BASE ∪ OVERLAY
        // body is the pre-deletion image the policy decides.
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::AdmitAll
        ) {
            for row in &matched {
                if let Err(e) = self.stage_admit_kv_write(
                    rls_write_check,
                    &row.body,
                    &row.doc_id,
                    did.as_u64(),
                    tid,
                    collection,
                ) {
                    return self.response_error(task, e);
                }
            }
        }

        let deleted = matched.len();
        for row in &matched {
            if let Err(e) = self.clear_kv_staged_ttl(txn_id, &coll_key, row.surrogate, &row.doc_id)
            {
                return self.response_error(task, e);
            }
            if let Err(e) = self.txn_overlay_mut(txn_id).insert_tombstone(
                coll_key.clone(),
                row.surrogate,
                &row.doc_id,
            ) {
                return self.response_error(task, e);
            }
        }
        match response_codec::encode_count("deleted", deleted) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(task, e),
        }
    }

    /// The BASE ∪ OVERLAY row set a KV predicate DML stages against, each
    /// row bound to the surrogate its staged entry lands on. The base set is
    /// the live handler's own scan read at `system_as_of`: the block's
    /// snapshot, or the current rows.
    fn stage_kv_predicate_rows(
        &mut self,
        task: &ExecutionTask,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        filter_bytes: &[u8],
        system_as_of: Option<i64>,
    ) -> Result<Vec<KvStageMatch>, Response> {
        let crs = self.crs_context();
        let (did, tid) = (coll_key.0.as_u64(), coll_key.1.as_u64());
        let collection = coll_key.2.as_str();
        let filters: Vec<ScanFilter> =
            decode_scan_filters(filter_bytes, "kv predicate dml filters")
                .map_err(|e| self.response_error(task, e))?;
        // Deterministic: Calvin staging pins the epoch anchor every replica
        // shares, and session staging runs on the leader alone.
        let mut rows = self
            .kv_predicate_matches_at(
                did,
                tid,
                collection,
                filter_bytes,
                system_as_of,
                self.kv_read_now_ms(),
            )
            .map_err(|e| self.response_error(task, e))?;

        // `merge_kv_overlay_into_scan` takes an infallible predicate, so a
        // division/modulo-by-zero is held and returned once the merge ends.
        let kv_shape = self.kv_row_shape_of(did, tid, collection);
        let held = HeldEvalError::default();
        let matches = |key: &[u8], value: &[u8]| {
            if filters.is_empty() {
                return true;
            }
            held.check(|| {
                let (_key, row) = kv_row_to_doc_with_shape(key, value, kv_shape.as_shape())
                    .map_err(|e| EvalError::ArgumentValue {
                        function: "kv_row",
                        position: 1,
                        reason: format!("cannot present KV row: {e}"),
                    })?;
                ScanFilter::all_match_binary(&filters, &row, &crs)
            })
        };
        self.merge_kv_overlay_into_scan(txn_id, coll_key, &mut rows, &matches)
            .map_err(|e| self.response_error(task, e))?;
        let rows = held
            .finish::<_, crate::Error>(rows)
            .map_err(|e| self.response_error(task, e))?;

        let mut matched = Vec::with_capacity(rows.len());
        let mut claimed = std::collections::HashSet::with_capacity(rows.len());
        for (key, body) in rows {
            // Every row the merge kept is present under BASE ∪ OVERLAY, so a
            // `None` here can only be a row that expired between the scan and
            // this lookup: it is no longer a match.
            let Some((mut surrogate, mut wal_surrogate)) = self
                .resolve_kv_stage_slot(txn_id, coll_key, &key)
                .map_err(|e| self.response_error(task, e))?
            else {
                continue;
            };
            if !claimed.insert(surrogate.0) {
                let fresh = self
                    .txn_overlay_mut(txn_id)
                    .allocate_slot(coll_key)
                    .map_err(|e| self.response_error(task, e))?;
                wal_surrogate =
                    wal_surrogate.or_else(|| (surrogate.as_u32() != 0).then_some(surrogate.0));
                surrogate = nodedb_types::Surrogate::new(fresh);
                claimed.insert(fresh);
            }
            matched.push(KvStageMatch {
                doc_id: kv_row_identity(&key),
                key,
                surrogate: surrogate.as_u32(),
                wal_surrogate,
                body,
            });
        }
        Ok(matched)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_types::Surrogate;

    use super::*;
    use crate::bridge::envelope::{
        Admission, ExemptReason, PhysicalPlan, Priority, Request, Status,
    };
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::transaction::overlay::Staged;
    use crate::engine::kv::KvPutParams;
    use crate::engine::kv::current_ms;
    use crate::types::*;

    fn make_task() -> ExecutionTask {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
            document_id: "y".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        });

        ExecutionTask::new(Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan,
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::User,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::Read),
        })
    }

    fn body(n: i64) -> Vec<u8> {
        nodedb_types::json_to_msgpack(&serde_json::json!({ "n": n })).unwrap()
    }

    fn filters_n_gt(n: i64) -> Vec<u8> {
        let f = vec![ScanFilter {
            field: "n".into(),
            op: nodedb_query::scan_filter::FilterOp::Gt,
            value: nodedb_types::Value::Integer(n),
            clauses: Vec::new(),
            expr: None,
        }];
        zerompk::to_msgpack_vec(&f).unwrap()
    }

    fn put_base(core: &mut CoreLoop, key: &[u8], n: i64, surrogate: u32) {
        core.kv_engine
            .put(KvPutParams {
                database_id: DatabaseId::DEFAULT.as_u64(),
                tenant_id: 1,
                collection: "c",
                key,
                value: &body(n),
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: Surrogate::new(surrogate),
            })
            .expect("a bound row writes");
    }

    fn coll_key() -> (DatabaseId, TenantId, String) {
        (DatabaseId::DEFAULT, TenantId::new(1), "c".to_string())
    }

    /// The count under `key` in a `{"<key>": n}` reply.
    fn count_field(resp: &Response, key: &str) -> u64 {
        let v: serde_json::Value =
            nodedb_types::json_from_msgpack(resp.payload.as_bytes()).unwrap();
        v[key].as_u64().unwrap()
    }

    #[test]
    fn predicate_delete_tombstones_base_matches_and_reports_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        put_base(&mut core, b"a", 1, 10);
        put_base(&mut core, b"b", 5, 11);
        let task = make_task();
        let txn_id = TxnId::new(1);

        let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(2),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            limit: None,
        });
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(count_field(&resp, "deleted"), 1);
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        assert_eq!(
            overlay
                .get_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
                .unwrap()
                .as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(
            overlay.get(&coll_key(), 11).unwrap().as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(
            overlay
                .get_by_doc_id(&coll_key(), &kv_row_identity(b"a"))
                .unwrap()
                .as_deref(),
            None
        );
    }

    #[test]
    fn predicate_update_sees_staged_put_and_hides_staged_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        put_base(&mut core, b"a", 5, 10);
        put_base(&mut core, b"b", 5, 11);
        let task = make_task();
        let txn_id = TxnId::new(1);
        // `a` is tombstoned this transaction; `z` is staged this transaction.
        core.txn_overlay_mut(txn_id)
            .insert_tombstone(coll_key(), 10, &kv_row_identity(b"a"))
            .unwrap();
        core.txn_overlay_mut(txn_id)
            .insert_put(coll_key(), 12, &kv_row_identity(b"z"), body(9))
            .unwrap();

        let updates = vec![(
            "n".to_string(),
            nodedb_physical::physical_plan::UpdateValue::Literal(
                nodedb_types::json_to_msgpack(&serde_json::json!(0)).unwrap(),
            ),
        )];
        let resp = core.stage_kv_predicate_update(StageKvPredicateUpdateParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(2),
            updates: &updates,
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            declared: &[],
        });
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(
            count_field(&resp, "affected"),
            2,
            "base `b` and staged `z` match; tombstoned `a` does not"
        );
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        for (key, surrogate) in [(&b"b"[..], 11u32), (&b"z"[..], 12u32)] {
            let staged = overlay.get(&coll_key(), surrogate).unwrap();
            let Some(Staged::Put(staged)) = staged.as_deref() else {
                panic!("{key:?} must be a staged put");
            };
            let v: serde_json::Value = nodedb_types::json_from_msgpack(staged).unwrap();
            assert_eq!(v["n"], serde_json::json!(0));
        }
        assert_eq!(
            overlay.get(&coll_key(), 10).unwrap().as_deref(),
            Some(&Staged::Tombstone)
        );
    }

    #[test]
    fn predicate_dml_matching_nothing_reports_zero_and_stages_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        put_base(&mut core, b"a", 1, 10);
        let task = make_task();
        let txn_id = TxnId::new(1);

        let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(100),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            limit: None,
        });
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(count_field(&resp, "deleted"), 0);
        assert!(core.txn_overlays.get(&txn_id).is_none_or(|o| o.is_empty()));
    }

    /// The newest system-time ordinal any version of `key` carries.
    fn newest_ordinal(core: &CoreLoop, key: &[u8]) -> i64 {
        let (rows, _) = core.kv_engine.scan_at(crate::engine::kv::KvVersionedScan {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "c",
            cursor: &[],
            count: usize::MAX,
            now_ms: current_ms(),
            match_pattern: None,
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::AllVersions,
        });
        rows.iter()
            .filter(|row| row.key == key)
            .map(|row| row.sys_from)
            .max()
            .expect("the key has a version")
    }

    /// Inside a block the predicate matches the rows visible at the block's
    /// snapshot plus the block's own staged writes. A write committed after
    /// the snapshot is not matched.
    #[test]
    fn predicate_dml_at_the_snapshot_ignores_a_later_commit_and_sees_staged_rows() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        put_base(&mut core, b"a", 5, 10);
        put_base(&mut core, b"b", 1, 11);
        let snapshot = newest_ordinal(&core, b"a").max(newest_ordinal(&core, b"b"));
        // A concurrent commit after the snapshot moves `b` into the predicate.
        put_base(&mut core, b"b", 9, 11);
        assert!(newest_ordinal(&core, b"b") > snapshot);
        let task = make_task();
        let txn_id = TxnId::new(1);
        core.txn_overlay_mut(txn_id)
            .insert_put(coll_key(), 12, &kv_row_identity(b"z"), body(7))
            .unwrap();

        let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(2),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: Some(snapshot),
            limit: None,
        });
        assert_eq!(resp.status, Status::Ok);
        assert_eq!(
            count_field(&resp, "deleted"),
            2,
            "snapshot row `a` and staged `z` match; `b` changed after the snapshot"
        );
        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        assert_eq!(
            overlay.get(&coll_key(), 10).unwrap().as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(
            overlay.get(&coll_key(), 12).unwrap().as_deref(),
            Some(&Staged::Tombstone)
        );
        assert_eq!(overlay.get(&coll_key(), 11).unwrap().as_deref(), None);

        // The same statement at the current state matches the later commit.
        let current_txn = TxnId::new(2);
        let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
            task: &task,
            tid: 1,
            txn_id: current_txn,
            collection: "c",
            filter_bytes: &filters_n_gt(2),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            limit: None,
        });
        assert_eq!(count_field(&resp, "deleted"), 2, "current `a` and `b`");
    }

    #[test]
    fn predicate_update_and_delete_clear_prior_staged_ttls_and_respect_rollback() {
        use crate::data::executor::handlers::transaction::overlay::StagedTtl;
        use nodedb_physical::physical_plan::{KvOp, UpdateValue};
        use nodedb_types::QualifiedCollection;

        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        core.epoch_system_ms = Some(1_000_000);
        put_base(&mut core, b"a", 10, 10);
        put_base(&mut core, b"b", 20, 11);
        let task = make_task();
        let txn_id = TxnId::new(41);
        let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "c");

        for k in [b"a".as_slice(), b"b"] {
            let exp = KvOp::Expire {
                collection: coll.clone(),
                key: k.to_vec(),
                ttl_ms: 50_000,
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            };
            assert_eq!(
                core.execute_stage_kv(&task, 1, txn_id, &exp).status,
                Status::Ok
            );
        }
        let sp = core.txn_overlays.get(&txn_id).unwrap().journal_len();

        let updates = vec![(
            "n".to_string(),
            UpdateValue::Literal(nodedb_types::json_to_msgpack(&serde_json::json!(15)).unwrap()),
        )];
        let upd_resp = core.stage_kv_predicate_update(StageKvPredicateUpdateParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(15),
            updates: &updates,
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            declared: &[],
        });
        assert_eq!(upd_resp.status, Status::Ok);
        assert_eq!(count_field(&upd_resp, "affected"), 1);

        let del_resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
            task: &task,
            tid: 1,
            txn_id,
            collection: "c",
            filter_bytes: &filters_n_gt(12),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            system_as_of: None,
            limit: None,
        });
        assert_eq!(del_resp.status, Status::Ok);
        assert_eq!(count_field(&del_resp, "deleted"), 1);

        let overlay = core.txn_overlays.get(&txn_id).unwrap();
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
                .unwrap(),
            Some(StagedTtl::Persist)
        );
        // `a` did not match `n > 15` and remains `ExpireAt`.
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"a"))
                .unwrap(),
            Some(StagedTtl::ExpireAt(1_050_000))
        );

        // Savepoint rollback restores `b`'s ExpireAt.
        core.txn_overlay_mut(txn_id).rollback_to(sp).unwrap();
        assert_eq!(
            core.txn_overlays
                .get(&txn_id)
                .unwrap()
                .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
                .unwrap(),
            Some(StagedTtl::ExpireAt(1_050_000))
        );
    }
}
