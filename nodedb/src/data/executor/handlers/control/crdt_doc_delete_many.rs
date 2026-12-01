// SPDX-License-Identifier: BUSL-1.1

//! Batch document-row delete for CRDT collections (`CrdtOp::DocDeleteMany`).
//!
//! Each bound target deletes its sparse projection with the full index
//! cascade first and then tombstones its row in Loro. A Loro failure reverses
//! that target's committed sparse delete so storage and Loro stay in step.
//! Once any row of the batch has landed, a later error fail-stops the core and
//! emits a partial-apply refusal so recovery replays the WAL record.

use nodedb_physical::physical_plan::{CrdtDeleteTarget, ReturningSpec};
use nodedb_types::Value;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::handlers::partial_refusal::refusal_after_rows;
use crate::data::executor::handlers::transaction::undo::document_outcome::{
    DocumentRow, push_delete_undo,
};
use crate::data::executor::handlers::transaction::undo::memory::abort_error;
use crate::data::executor::handlers::unbound_surrogate::refuse_unbound;
use crate::data::executor::handlers::{returning_doc, returning_rows};
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::{RowIdentity, StorageKey};

/// Borrowed arguments for [`CoreLoop::execute_crdt_doc_delete_many`].
pub(in crate::data::executor) struct CrdtDocDeleteMany<'a> {
    pub collection: &'a str,
    pub targets: &'a [CrdtDeleteTarget],
    pub returning: Option<&'a ReturningSpec>,
    /// Compiled RLS read policy gating the `RETURNING` rows. Empty = no policy.
    pub rls_filters: &'a [u8],
}

impl CoreLoop {
    /// Delete a batch of CRDT document rows: validate every bound target and
    /// open the CRDT engine before mutating, then delete each bound row from
    /// the sparse store and Loro, emit CDC delete events, and project
    /// `RETURNING`.
    pub(in crate::data::executor) fn execute_crdt_doc_delete_many(
        &mut self,
        task: &ExecutionTask,
        args: CrdtDocDeleteMany<'_>,
    ) -> Response {
        let CrdtDocDeleteMany {
            collection,
            targets,
            returning,
            rls_filters,
        } = args;
        debug!(
            core = self.core_id,
            %collection,
            targets = targets.len(),
            "crdt doc delete many"
        );

        for target in targets {
            if let Some(surrogate) = target.surrogate
                && let Some(refusal) = refuse_unbound("crdt", collection, surrogate)
            {
                return self.response_error(task, refusal);
            }
        }

        let tenant_id = task.request.tenant_id;
        // Open the engine before mutating storage so a missing/corrupt tenant
        // engine refuses cleanly with nothing changed.
        if let Err(e) = self.get_crdt_engine(task.request.database_id, tenant_id) {
            return self.response_error(task, e);
        }

        let database_id = task.request.database_id.as_u64();
        let tid = tenant_id.as_u64();
        let strict_schema = returning
            .is_some()
            .then(|| self.resolve_strict_schema(database_id, tid, collection))
            .flatten();
        let identity_col = returning
            .map(|_| self.identity_column(database_id, tid, collection))
            .unwrap_or_default();

        let mut landed = 0usize;
        let mut removed = 0usize;
        let mut docs: Vec<Value> = Vec::new();

        for target in targets {
            let Some(surrogate) = target.surrogate else {
                continue;
            };
            let storage_key = StorageKey::for_surrogate(surrogate);
            let outcome = match self.delete_projected_row(
                task,
                tid,
                collection,
                &target.document_id,
                surrogate,
            ) {
                Ok(outcome) => outcome,
                Err(e) => return self.crdt_delete_many_stopped(task, collection, landed, e),
            };
            let row = DocumentRow {
                collection,
                storage_key,
            };
            let tombstone = self
                .get_crdt_engine(task.request.database_id, tenant_id)
                .and_then(|engine| engine.doc_delete(collection, &target.document_id));
            if let Err(e) = tombstone {
                let mut undo = Vec::new();
                push_delete_undo(&mut undo, row, outcome);
                let reversed = self.undo_memory_effects(database_id, tid, undo);
                return self.crdt_delete_many_stopped(
                    task,
                    collection,
                    landed,
                    abort_error(e, reversed),
                );
            }

            let prior_value = outcome.prior_value.clone();
            if self.recording_redo_undo() {
                let mut undo = Vec::new();
                push_delete_undo(&mut undo, row, outcome);
                self.record_redo_undo(undo);
            }
            landed += 1;

            if let Some(prior_bytes) = prior_value.as_deref() {
                removed += 1;
                let identity = RowIdentity::from_user_key(&target.document_id);
                self.emit_document_delete_event(
                    task,
                    tid,
                    collection,
                    identity.clone(),
                    Some(prior_bytes),
                );
                if returning.is_some() {
                    match returning_doc::from_stored(
                        prior_bytes,
                        &identity,
                        strict_schema.as_ref(),
                        &identity_col,
                    ) {
                        Ok(doc) => docs.push(doc),
                        Err(e) => {
                            let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
                            return self.response_error(task, code);
                        }
                    }
                }
            }
        }

        if removed > 0 {
            self.checkpoint_coordinator.mark_dirty("crdt", removed);
        }

        if let Some(spec) = returning {
            match returning_rows::build_rows_payload(spec, rls_filters, &docs, &self.crs_context())
            {
                Ok(payload) => self.response_with_payload(task, payload),
                Err(e) => {
                    let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
                    self.response_error(task, code)
                }
            }
        } else {
            self.response_affected(task, removed as u64)
        }
    }

    fn crdt_delete_many_stopped(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        landed: usize,
        e: crate::Error,
    ) -> Response {
        if landed > 0 {
            self.fail_stop_core(
                FailStopCause::PostInstallFailed,
                &format!(
                    "batch DELETE on CRDT collection '{collection}' removed {landed} rows, then \
                     stopped: {e}"
                ),
            );
        }
        let code = refusal_after_rows(landed as u64, ErrorCode::from(e));
        self.response_error(task, code)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{
        ReturningColumns, ReturningItem, ReturningSpec, ValidTimeChange,
    };
    use nodedb_types::Surrogate;

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::control::crdt_doc::{CrdtDocDelete, CrdtDocUpsert};
    use crate::data::executor::response_codec::RowsPayload;
    use crate::engine::document::store::{CollectionConfig, IndexPath};
    use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
    use crate::event::{WriteEvent, WriteOp};
    use crate::types::{DatabaseId, TenantId};

    const DB: u64 = 0;
    const TID: u64 = 1;
    const COLL: &str = "notes";

    fn upsert(core: &mut CoreLoop, task: &ExecutionTask, id: &str, s: u32, fields_json: &str) {
        let json: serde_json::Value = sonic_rs::from_str(fields_json).expect("fields JSON");
        let Value::Object(fields) = nodedb_types::conversion::json_to_value(json) else {
            panic!("fields JSON is an object");
        };
        let encoded =
            nodedb_physical::physical_plan::encode_fields_body(&fields).expect("encode fields");
        let resp = core.execute_crdt_doc_upsert(
            task,
            CrdtDocUpsert {
                collection: COLL,
                document_id: id,
                fields: &encoded,
                surrogate: Surrogate::new(s),
                partial: false,
                valid_time: ValidTimeChange::default(),
                returning: None,
                rls_filters: &[],
                judge_guards: true,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }

    fn target(id: &str, s: Option<u32>) -> CrdtDeleteTarget {
        CrdtDeleteTarget {
            document_id: id.to_string(),
            surrogate: s.map(Surrogate::new),
        }
    }

    fn crdt_has(core: &mut CoreLoop, id: &str) -> bool {
        core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
            .expect("engine")
            .read_row(COLL, id)
            .is_some()
    }

    fn sparse_has(core: &CoreLoop, s: u32) -> bool {
        core.sparse
            .get(DB, TID, COLL, &StorageKey::for_surrogate(Surrogate::new(s)))
            .expect("sparse get")
            .is_some()
    }

    fn affected(resp: &Response) -> u64 {
        let v = nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("payload");
        v["affected"].as_u64().expect("affected count")
    }

    #[test]
    fn mixed_bound_unbound_and_absent_deletes_matching_rows_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        upsert(&mut core, &task, "n1", 7, r#"{"a":1}"#);
        upsert(&mut core, &task, "n2", 8, r#"{"a":2}"#);
        upsert(&mut core, &task, "n3", 9, r#"{"a":3}"#);
        // Remove `n2` first so its surrogate stays bound while its row is gone.
        assert_eq!(
            core.execute_crdt_doc_delete(
                &task,
                CrdtDocDelete {
                    collection: COLL,
                    document_id: "n2",
                    surrogate: Some(Surrogate::new(8)),
                    returning: None,
                    rls_filters: &[],
                },
            )
            .status,
            Status::Ok
        );

        let targets = [
            target("n1", Some(7)),
            target("n2", Some(8)),
            target("absent", Some(10)),
            target("ghost", None),
        ];
        let resp = core.execute_crdt_doc_delete_many(
            &task,
            CrdtDocDeleteMany {
                collection: COLL,
                targets: &targets,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert_eq!(affected(&resp), 1);
        assert!(!crdt_has(&mut core, "n1") && !sparse_has(&core, 7));
        assert!(crdt_has(&mut core, "n3") && sparse_has(&core, 9));
    }

    #[test]
    fn returning_rls_filters_index_cascade_and_cdc_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let mut config = CollectionConfig::new(COLL);
        config.index_paths.push(IndexPath::new("tag"));
        core.doc_configs.insert(
            (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
            config,
        );
        core.maintain_registered_paths_for_test();
        let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 32);
        core.set_event_producer(producers.pop().expect("producer"));
        let mut events: EventConsumerRx = consumers.pop().expect("consumer");

        let task = make_default_task();
        upsert(
            &mut core,
            &task,
            "n1",
            7,
            r#"{"tag":"keep","owner":"alice"}"#,
        );
        upsert(&mut core, &task, "n2", 8, r#"{"tag":"drop","owner":"bob"}"#);
        upsert(&mut core, &task, "n3", 9, r#"{"tag":"keep","owner":"bob"}"#);
        while events.try_recv().is_some() {}

        let spec = ReturningSpec {
            columns: ReturningColumns::Named(vec![
                ReturningItem::Column {
                    name: "id".into(),
                    alias: None,
                },
                ReturningItem::Column {
                    name: "tag".into(),
                    alias: None,
                },
            ]),
            precommit: None,
        };
        let rls_filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode filter");

        let targets = [
            target("n1", Some(7)),
            target("n2", Some(8)),
            target("ghost", None),
        ];
        let resp = core.execute_crdt_doc_delete_many(
            &task,
            CrdtDocDeleteMany {
                collection: COLL,
                targets: &targets,
                returning: Some(&spec),
                rls_filters: &rls_filters,
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let payload: RowsPayload =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("RowsPayload");
        assert_eq!(payload.columns, vec!["id", "tag"]);
        assert_eq!(payload.rows.len(), 1, "RLS read policy hides n1");
        assert_eq!(payload.rows[0][0].0, Value::String("n2".into()));
        assert_eq!(payload.rows[0][1].0, Value::String("drop".into()));

        assert!(!crdt_has(&mut core, "n1") && !sparse_has(&core, 7));
        assert!(!crdt_has(&mut core, "n2") && !sparse_has(&core, 8));
        assert!(crdt_has(&mut core, "n3") && sparse_has(&core, 9));

        assert!(
            core.sparse
                .versioned_index_lookup_as_of(DB, TID, COLL, "tag", "drop", None)
                .expect("lookup deleted tag")
                .is_empty(),
            "secondary index entry for deleted row must be removed"
        );
        assert_eq!(
            core.sparse
                .versioned_index_lookup_as_of(DB, TID, COLL, "tag", "keep", None)
                .expect("lookup surviving tag"),
            vec![StorageKey::for_surrogate(Surrogate::new(9))]
        );

        let emitted: Vec<WriteEvent> = std::iter::from_fn(|| events.try_recv()).collect();
        assert_eq!(emitted.len(), 2);
        assert!(emitted.iter().all(|e| e.op == WriteOp::Delete));
        let row_ids: Vec<&str> = emitted.iter().map(|e| e.row_id.as_str()).collect();
        assert_eq!(row_ids, vec!["n1", "n2"]);
        assert!(emitted.iter().all(|e| e.old_value.is_some()));
    }

    #[test]
    fn error_after_first_row_fail_stops_while_zero_landed_does_not() {
        let break_row = |core: &mut CoreLoop, s: u32| {
            let mut config = CollectionConfig::new(COLL);
            config.index_paths.push(IndexPath::new("a"));
            core.doc_configs.insert(
                (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
                config,
            );
            core.maintain_registered_paths_for_test();
            let key = StorageKey::for_surrogate(Surrogate::new(s));
            core.sparse
                .put(DB, TID, COLL, &key, &[0xc1], core.bitemporal_ordinal())
                .expect("corrupt row");
            core.doc_cache.invalidate(DB, TID, COLL, &key);
        };

        // Failure on the first target: 0 landed -> no fail-stop, second target intact.
        let dir1 = tempfile::tempdir().expect("tempdir");
        let (mut core1, _r1, _w1) = make_core_with_dir(dir1.path());
        let task1 = make_default_task();
        upsert(&mut core1, &task1, "n1", 7, r#"{"a":1}"#);
        upsert(&mut core1, &task1, "n2", 8, r#"{"a":2}"#);
        break_row(&mut core1, 7);
        let t1 = [target("n1", Some(7)), target("n2", Some(8))];
        let err0 = core1.execute_crdt_doc_delete_many(
            &task1,
            CrdtDocDeleteMany {
                collection: COLL,
                targets: &t1,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(err0.status, Status::Error);
        assert!(!core1.is_fail_stopped());
        assert!(crdt_has(&mut core1, "n2") && sparse_has(&core1, 8));

        // Failure on the second target: 1 landed -> core fail-stops.
        let dir2 = tempfile::tempdir().expect("tempdir");
        let (mut core2, _r2, _w2) = make_core_with_dir(dir2.path());
        let task2 = make_default_task();
        upsert(&mut core2, &task2, "n1", 7, r#"{"a":1}"#);
        upsert(&mut core2, &task2, "n2", 8, r#"{"a":2}"#);
        break_row(&mut core2, 8);
        let err1 = core2.execute_crdt_doc_delete_many(
            &task2,
            CrdtDocDeleteMany {
                collection: COLL,
                targets: &t1,
                returning: None,
                rls_filters: &[],
            },
        );
        assert_eq!(err1.status, Status::Error);
        assert!(core2.is_fail_stopped());
        assert!(!crdt_has(&mut core2, "n1") && !sparse_has(&core2, 7));
    }
}
