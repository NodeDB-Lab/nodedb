// SPDX-License-Identifier: BUSL-1.1

//! KV batch write handler: BatchPut.

use std::borrow::Cow;

use nodedb_physical::physical_plan::{KvBatchIntent, KvOp};
use tracing::debug;

use super::batch_plan::{PlannedKvRow, merge_batch_verb, plan_kv_batch};
use super::rls::admit_kv_batch_rows;
use super::search_index::KvSearchTarget;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::response_codec;
use crate::data::executor::task::ExecutionTask;
use crate::engine::kv::KvBatchPutParams;

/// Parameters for [`CoreLoop::execute_kv_batch_put`].
///
/// Bundles the plain data args so the method stays argument-count clean;
/// `task` (response routing) is passed separately since it isn't part of
/// the KV batch-put payload.
pub(in crate::data::executor) struct KvBatchPutArgs<'a> {
    pub did: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub entries: &'a [(Vec<u8>, Vec<u8>)],
    pub entry_ttls_ms: &'a [u64],
    /// What a key already stored, or repeated in `entries`, does.
    pub intent: &'a KvBatchIntent,
    pub surrogates: &'a [nodedb_types::Surrogate],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    /// When `Some`, return one row per written entry, in `entries` order.
    pub returning: Option<&'a nodedb_physical::physical_plan::ReturningSpec>,
    /// Compiled read policy bounding which of those rows may be shown back.
    pub rls_filters: &'a [u8],
    /// The declared columns the plan carries. A merged row re-types under
    /// them.
    pub declared: &'a [nodedb_physical::physical_plan::DeclaredColumn],
}

/// One `(key, value)` pair of a batch put.
type KvEntry = (Vec<u8>, Vec<u8>);

impl CoreLoop {
    pub(in crate::data::executor) fn execute_kv_batch_put(
        &mut self,
        task: &ExecutionTask,
        args: KvBatchPutArgs<'_>,
    ) -> Response {
        let KvBatchPutArgs {
            did,
            tid,
            collection,
            entries,
            entry_ttls_ms,
            intent,
            surrogates,
            rls_write_check,
            returning,
            rls_filters,
            declared,
        } = args;
        debug!(core = self.core_id, %collection, count = entries.len(), "kv batch put");

        // Memory budget check: reject new writes when over budget, as the
        // point writes do.
        if self.kv_engine.is_over_budget() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: "KV memory budget exceeded, retry later".into(),
                },
            );
        }

        // See `CoreLoop::kv_ttl_now_ms` for the precedence this resolves.
        let now_ms: u64 = self.kv_ttl_now_ms(task);
        let rows = match plan_kv_batch(
            collection,
            entries,
            intent,
            declared,
            &self.crs_context(),
            |key| Ok(self.kv_engine.get(did, tid, collection, key, now_ms)),
        ) {
            Ok(rows) => rows,
            Err(e) => return self.response_error(task, e),
        };
        if let Err(e) = admit_kv_batch_rows(
            rls_write_check,
            intent,
            &rows,
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, e);
        }
        for row in &rows {
            if let Err(e) = self.check_kv_constraints(did, tid, collection, &row.stored, row.key) {
                return self.response_error(task, e);
            }
        }

        // The entries the batch writes, with their surrogates and per-entry
        // TTLs: the batch itself when every entry stores verbatim.
        let written: Vec<KvEntry>;
        let written_surrogates: Vec<nodedb_types::Surrogate>;
        let written_ttls: Vec<u64>;
        let verbatim = rows.len() == entries.len()
            && rows
                .iter()
                .all(|row| matches!(row.stored, Cow::Borrowed(_)));
        let (write_entries, write_surrogates, write_ttls) = if verbatim {
            (entries, surrogates, entry_ttls_ms)
        } else {
            written = rows
                .iter()
                .map(|row| (row.key.to_vec(), row.stored.to_vec()))
                .collect();
            written_surrogates = rows
                .iter()
                .filter_map(|row| surrogates.get(row.index).copied())
                .collect();
            written_ttls = rows
                .iter()
                .map(|row| KvOp::batch_entry_ttl_ms(entry_ttls_ms, row.index))
                .collect();
            (
                written.as_slice(),
                written_surrogates.as_slice(),
                written_ttls.as_slice(),
            )
        };
        let search_target = KvSearchTarget::new(did, tid, collection);
        let mut undo = self.begin_kv_batch_search_undo(search_target, write_entries);
        let new_count = match self.kv_engine.batch_put(KvBatchPutParams {
            database_id: did,
            tenant_id: tid,
            collection,
            entries: write_entries,
            entry_ttls_ms: write_ttls,
            now_ms,
            surrogates: write_surrogates,
        }) {
            Ok(count) => count,
            Err(e) => return self.response_error(task, e),
        };
        if self.kv_needs_search_index(did, tid, collection) {
            for row in &rows {
                if let Err(e) = self.sync_kv_key_search(search_target, row.key, Some(&mut undo)) {
                    return self.rollback_kv_error(task, did, tid, undo, e);
                }
            }
        }
        if let Some(ref m) = self.metrics {
            for _ in &rows {
                m.record_kv_put();
            }
        }
        // One write event per written row: a batch INSERT fires the same row
        // triggers as the single-row form.
        for row in &rows {
            let op = if row.updated() {
                crate::event::WriteOp::Update
            } else {
                crate::event::WriteOp::Insert
            };
            self.emit_kv_write_event(
                task,
                collection,
                op,
                row.key,
                Some(row.stored.as_ref()),
                row.prior.as_deref(),
            );
        }
        // One WAL record covers the whole batch; record every written key's
        // version against that single LSN.
        if task.wal_lsn().is_some() {
            for row in &rows {
                if let Err(e) = self.note_kv_write(task, did, tid, collection, row.key) {
                    return self.response_error(task, e);
                }
            }
        }
        if let Some(spec) = returning {
            // One row per written row, in `entries` order — the order the
            // statement listed them, which is the order PostgreSQL returns
            // them in. Each projects the body it stored.
            let projected = stored_rows(&rows);
            return self.kv_stored_returning_response(
                task,
                did,
                tid,
                collection,
                spec,
                rls_filters,
                &projected,
            );
        }
        match intent {
            KvBatchIntent::Put => match response_codec::encode_count("inserted", new_count) {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => self.response_error(task, ErrorCode::from(e)),
            },
            // One count per row written, as one point op per row reports.
            KvBatchIntent::Upsert | KvBatchIntent::Insert | KvBatchIntent::InsertIfAbsent => {
                self.response_affected(task, rows.len() as u64)
            }
            KvBatchIntent::Merge { .. } => {
                self.response_affected_with_op(task, rows.len() as u64, merge_batch_verb(&rows))
            }
        }
    }
}

/// The `(key, stored body)` of every planned row, for a `RETURNING`
/// projection.
pub(in crate::data::executor) fn stored_rows<'r>(
    rows: &'r [PlannedKvRow<'_>],
) -> Vec<crate::data::executor::handlers::returning_rows::KvStoredRow<'r>> {
    rows.iter().map(|row| (row.key, &*row.stored)).collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate, Value};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

    const TID: u64 = 1;
    const COLL: &str = "kv_batch_takeover";

    fn doc(owner: &str, note: &str) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
            ("owner".to_string(), Value::String(owner.into())),
            ("note".to_string(), Value::String(note.into())),
        ])))
        .expect("encode kv doc")
    }

    fn bob_check() -> RlsWriteCheck {
        RlsWriteCheck::Predicate(
            zerompk::to_msgpack_vec(&vec![ScanFilter {
                field: "owner".into(),
                op: FilterOp::Eq,
                value: Value::String("bob".into()),
                clauses: Vec::new(),
                expr: None,
            }])
            .expect("predicate"),
        )
    }

    fn read_key(core: &CoreLoop, key: &[u8]) -> Option<Vec<u8>> {
        core.kv_engine.get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            key,
            crate::engine::kv::current_ms(),
        )
    }

    #[test]
    fn batch_put_blocks_owner_takeover_atomically_and_allows_own_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let did = DatabaseId::DEFAULT.as_u64();

        let alice_body = doc("alice", "orig");
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: COLL,
                key: b"k_alice",
                value: &alice_body,
                ttl_ms: 0,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: Surrogate::new(1),
            })
            .expect("seed alice");

        let check = bob_check();
        let hijack = doc("bob", "hijacked");
        let new_mine = doc("bob", "new");
        // Batch containing Bob's fresh key plus an overwrite of Alice's key must refuse atomically.
        for intent in [KvBatchIntent::Put, KvBatchIntent::Upsert] {
            let resp = core.execute_kv_batch_put(
                &task,
                KvBatchPutArgs {
                    did,
                    tid: TID,
                    collection: COLL,
                    entries: &[
                        (b"k_bob_new".to_vec(), new_mine.clone()),
                        (b"k_alice".to_vec(), hijack.clone()),
                    ],
                    entry_ttls_ms: &[],
                    intent: &intent,
                    surrogates: &[Surrogate::new(2), Surrogate::new(1)],
                    rls_write_check: &check,
                    returning: None,
                    rls_filters: &[],
                    declared: &[],
                },
            );
            assert_eq!(resp.status, Status::Error);
            assert!(matches!(
                resp.error_code.as_deref(),
                Some(ErrorCode::RejectedAuthz { .. })
            ));
            assert_eq!(
                read_key(&core, b"k_alice").as_deref(),
                Some(alice_body.as_slice())
            );
            assert_eq!(read_key(&core, b"k_bob_new"), None);
        }

        // Batch writing only Bob's fresh key + overwriting Bob's own key succeeds.
        let updated = doc("bob", "updated");
        let ok1 = core.execute_kv_batch_put(
            &task,
            KvBatchPutArgs {
                did,
                tid: TID,
                collection: COLL,
                entries: &[
                    (b"k_bob_new".to_vec(), new_mine),
                    (b"k_bob_new".to_vec(), updated.clone()),
                ],
                entry_ttls_ms: &[],
                intent: &KvBatchIntent::Upsert,
                surrogates: &[Surrogate::new(2), Surrogate::new(2)],
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
                declared: &[],
            },
        );
        assert_eq!(ok1.status, Status::Ok, "{:?}", ok1.error_code);
        assert_eq!(
            read_key(&core, b"k_bob_new").as_deref(),
            Some(updated.as_slice())
        );

        // PendingInjection fails closed even on an empty batch.
        let pending = core.execute_kv_batch_put(
            &task,
            KvBatchPutArgs {
                did,
                tid: TID,
                collection: COLL,
                entries: &[],
                entry_ttls_ms: &[],
                intent: &KvBatchIntent::Put,
                surrogates: &[],
                rls_write_check: &RlsWriteCheck::pending_injection(),
                returning: None,
                rls_filters: &[],
                declared: &[],
            },
        );
        assert_eq!(pending.status, Status::Error);
    }
}
