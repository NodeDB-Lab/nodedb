// SPDX-License-Identifier: BUSL-1.1

//! Sync-gated columnar delete and truncate: a `ColumnarOp::ResolvedDelete`
//! or `ColumnarOp::Truncate` that carries a Lite frame's provenance.
//!
//! The frame passes the idempotency gate first. A frame the gate does not
//! admit answers with its gate status and changes nothing. An admitted frame
//! applies through the same handler a SQL delete or truncate uses, then
//! advances the stream's high-water mark.
//!
//! A sync delete is idempotent. A key with no current row is skipped, never
//! refused: the producer deleted a row Origin no longer holds. The drift
//! check of the SQL path does not apply, because a sync frame was not
//! resolved against Origin's rows. A frame with no keys left still advances
//! the mark.
//!
//! WAL replay runs the same functions with the record's provenance, so a
//! replayed frame restores the mark exactly as the live apply set it.

use nodedb_types::Value;
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::{AckStatus, SyncProvenance};
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_truncate::TruncateHistory;
use crate::data::executor::sync_gate::{SyncAdmit, ack_status_from_admit};
use crate::data::executor::task::ExecutionTask;

/// A shipped key whose shape does not fit the collection's key columns.
#[derive(Debug, thiserror::Error)]
#[error("columnar sync delete on '{collection}': key {key:?} does not fit: {source}")]
struct KeyShapeError {
    collection: String,
    key: Box<Value>,
    source: Box<nodedb_columnar::ColumnarError>,
}

impl CoreLoop {
    /// Apply a sync delete of the rows `pks` names.
    ///
    /// Each key is the key column's value, or for a composite key a
    /// `Value::Array` of every key column in schema order. A key of the
    /// wrong shape refuses the frame terminally and consumes its sequence.
    pub(in crate::data::executor) fn execute_columnar_sync_delete(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        pks: &[Value],
        system_from: Option<i64>,
        provenance: &SyncProvenance,
    ) -> Response {
        if let Some(response) = self.sync_gate_refusal(task, provenance) {
            return response;
        }
        let rls_write_check = match &task.request.plan {
            crate::bridge::envelope::PhysicalPlan::Columnar(
                nodedb_physical::physical_plan::ColumnarOp::ResolvedDelete {
                    rls_write_check, ..
                },
            ) => rls_write_check,
            other => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!(
                            "columnar sync delete expected ResolvedDelete plan for '{collection}', got {other:?}"
                        ),
                    },
                );
            }
        };
        if matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::DenyNotInjected
        ) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!(
                        "write plan for '{collection}' reached columnar sync delete before RLS \
                         injection ran; this is an internal invariant break, not a policy rejection"
                    ),
                },
            );
        }

        let present = match self.present_columnar_keys(task, collection, pks) {
            Ok(present) => present,
            Err(e) => {
                return self.sync_reject_response(
                    task,
                    ViolationType::SchemaViolation {
                        field: "primary key".into(),
                        reason: e.to_string(),
                    },
                    provenance,
                );
            }
        };
        debug!(
            core = self.core_id,
            %collection,
            shipped = pks.len(),
            present = present.len(),
            "columnar sync delete"
        );

        if !present.is_empty() {
            if let Err(e) =
                self.admit_columnar_sync_delete_rows(task, collection, &present, rls_write_check)
            {
                return self.sync_or_error_response(
                    task,
                    ErrorCode::from(e),
                    collection,
                    Some(provenance),
                );
            }
            let response = self.execute_columnar_resolved_delete(
                task,
                crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                    collection,
                    pks: &present,
                    system_from,
                    returning: None,
                    rls_filters: &[],
                },
                None,
            );
            if response.status != Status::Ok {
                return response;
            }
        }
        self.sync_applied_response(task, provenance)
    }

    fn admit_columnar_sync_delete_rows(
        &self,
        task: &ExecutionTask,
        collection: &str,
        present: &[Value],
        rls_write_check: &nodedb_types::RlsWriteCheck,
    ) -> crate::Result<()> {
        if !matches!(
            rls_write_check.decision(),
            nodedb_types::WriteGateDecision::Evaluate(_)
        ) {
            return Ok(());
        }
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let engine = self
            .columnar_engines
            .get(&key)
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("columnar engine missing for collection '{collection}'"),
            })?;
        let schema = engine.schema().clone();
        let crs = self.crs_context();
        let tid = task.request.tenant_id.as_u64();
        for pk in present {
            let pk_bytes = engine
                .encode_key(pk)
                .map_err(|source| crate::Error::Internal {
                    detail: format!(
                        "columnar sync delete pre-image key encode on '{collection}': {source}"
                    ),
                })?;
            let row = self
                .read_columnar_row_by_pk(&key, &pk_bytes)?
                .ok_or_else(|| crate::Error::RejectedAuthz {
                    tenant_id: crate::types::TenantId::new(tid),
                    resource: format!(
                        "RLS write policy on '{collection}': target row pre-image missing, failing closed"
                    ),
                })?;
            crate::data::executor::handlers::rls_write_gate::admit_columnar_row(
                rls_write_check,
                &row,
                &schema,
                tid,
                collection,
                &crs,
            )?;
        }
        Ok(())
    }

    /// Apply a sync truncate of the collection.
    pub(in crate::data::executor) fn execute_columnar_sync_truncate(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        history: TruncateHistory,
        provenance: &SyncProvenance,
    ) -> Response {
        if let Some(response) = self.sync_gate_refusal(task, provenance) {
            return response;
        }
        let response = self.execute_columnar_truncate(task, collection, history, None);
        if response.status != Status::Ok {
            return response;
        }
        self.sync_applied_response(task, provenance)
    }

    /// The gate's answer for a frame it does not admit. `None` admits the
    /// frame.
    fn sync_gate_refusal(
        &mut self,
        task: &ExecutionTask,
        provenance: &SyncProvenance,
    ) -> Option<Response> {
        match self.sync_admit(provenance) {
            SyncAdmit::Apply => None,
            admit @ (SyncAdmit::Duplicate | SyncAdmit::Fenced | SyncAdmit::Gap { .. }) => {
                let applied_seq = self.sync_hwm_value(provenance.producer_id, provenance.stream_id);
                Some(self.sync_ack_response(task, ack_status_from_admit(&admit), applied_seq))
            }
        }
    }

    /// Advance the mark past an applied frame and answer `Applied`.
    fn sync_applied_response(
        &mut self,
        task: &ExecutionTask,
        provenance: &SyncProvenance,
    ) -> Response {
        self.sync_commit(provenance);
        let applied_seq = self.sync_hwm_value(provenance.producer_id, provenance.stream_id);
        self.sync_ack_response(task, AckStatus::Applied, applied_seq)
    }

    /// The keys of `pks` that name a current row, in order.
    ///
    /// A collection with no engine on this core holds no row. `Err` names a
    /// key whose shape does not fit the collection's key columns.
    fn present_columnar_keys(
        &self,
        task: &ExecutionTask,
        collection: &str,
        pks: &[Value],
    ) -> Result<Vec<Value>, KeyShapeError> {
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        let Some(engine) = self.columnar_engines.get(&key) else {
            return Ok(Vec::new());
        };
        let mut present = Vec::with_capacity(pks.len());
        for pk in pks {
            let bytes = engine.encode_key(pk).map_err(|source| KeyShapeError {
                collection: collection.to_string(),
                key: Box::new(pk.clone()),
                source: Box::new(source),
            })?;
            if engine.pk_index().get(&bytes).is_some() {
                present.push(pk.clone());
            }
        }
        Ok(present)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_physical::physical_plan::ColumnarInsertIntent;
    use nodedb_types::RlsWriteCheck;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::sync::wire::{SyncAckResult, SyncOutcome};

    use super::*;
    use crate::bridge::envelope::ErrorCode;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::columnar_mutation::ColumnarDml;
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;

    const SINGLE: &str = "single_pk";
    const COMPOSITE: &str = "composite_pk";

    fn prov(epoch: u64, seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id: 21,
            epoch,
            stream_id: 9,
            seq,
        }
    }

    fn single_schema() -> Vec<u8> {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        zerompk::to_msgpack_vec(&schema).expect("encode schema")
    }

    fn composite_schema() -> Vec<u8> {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("region", ColumnType::String).with_primary_key(),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        zerompk::to_msgpack_vec(&schema).expect("encode schema")
    }

    fn single_row(id: i64) -> Value {
        Value::Object(HashMap::from([
            ("id".to_string(), Value::Integer(id)),
            ("v".to_string(), Value::Integer(id * 10)),
        ]))
    }

    fn composite_row(region: &str, id: i64) -> Value {
        Value::Object(HashMap::from([
            ("region".to_string(), Value::String(region.into())),
            ("id".to_string(), Value::Integer(id)),
            ("v".to_string(), Value::Integer(id * 10)),
        ]))
    }

    fn composite_key(region: &str, id: i64) -> Value {
        Value::Array(vec![Value::String(region.into()), Value::Integer(id)])
    }

    fn seed(core: &mut CoreLoop, collection: &str, schema: &[u8], rows: Vec<Value>) {
        let task = make_default_task();
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
        let response = core.execute_columnar_insert(
            &task,
            ColumnarInsertParams {
                collection,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: schema,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    }

    fn live_rows(core: &CoreLoop, collection: &str) -> usize {
        let task = make_default_task();
        let key = (
            task.request.database_id,
            task.request.tenant_id,
            collection.to_string(),
        );
        core.columnar_engines
            .get(&key)
            .map_or(0, |engine| engine.live_row_count())
    }

    fn sync_delete_with_check(
        core: &mut CoreLoop,
        collection: &str,
        pks: &[Value],
        p: &SyncProvenance,
        rls_write_check: RlsWriteCheck,
    ) -> Response {
        let mut task = make_default_task();
        task.request.plan = crate::bridge::envelope::PhysicalPlan::Columnar(
            nodedb_physical::physical_plan::ColumnarOp::ResolvedDelete {
                collection: nodedb_types::QualifiedCollection::new(
                    task.request.database_id,
                    collection,
                ),
                pks: pks.to_vec(),
                expected_versions: Vec::new(),
                system_from: None,
                rls_write_check,
                provenance: Some(p.clone()),
                returning: None,
                rls_filters: Vec::new(),
            },
        );
        core.execute_columnar_sync_delete(&task, collection, pks, None, p)
    }

    fn sync_delete(
        core: &mut CoreLoop,
        collection: &str,
        pks: &[Value],
        p: &SyncProvenance,
    ) -> Response {
        sync_delete_with_check(core, collection, pks, p, RlsWriteCheck::NoPolicyApplies)
    }

    fn sync_truncate(core: &mut CoreLoop, collection: &str, p: &SyncProvenance) -> Response {
        let task = make_default_task();
        core.execute_columnar_sync_truncate(&task, collection, TruncateHistory::of(false, None), p)
    }

    fn ack(response: &Response) -> SyncAckResult {
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        zerompk::from_msgpack(&response.payload).expect("typed ack")
    }

    #[test]
    fn sync_delete_applies_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &single_schema(),
            vec![single_row(1), single_row(2)],
        );

        let result = ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(1, 1),
        ));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 1);
        assert_eq!(live_rows(&core, SINGLE), 1);
    }

    #[test]
    fn duplicate_sync_delete_keeps_a_reinserted_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);
        ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(1, 1),
        ));
        assert_eq!(live_rows(&core, SINGLE), 0);

        seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);
        let result = ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(1, 1),
        ));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Duplicate));
        assert_eq!(result.applied_seq, 1);
        assert_eq!(
            live_rows(&core, SINGLE),
            1,
            "a duplicate frame deletes nothing"
        );
    }

    #[test]
    fn missing_key_is_skipped_and_the_frame_commits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &single_schema(),
            vec![single_row(1), single_row(2)],
        );

        let pks = [Value::Integer(99), Value::Integer(2)];
        let result = ack(&sync_delete(&mut core, SINGLE, &pks, &prov(1, 1)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 1);
        assert_eq!(live_rows(&core, SINGLE), 1);

        // A collection this core never wrote holds no row: the frame commits.
        let result = ack(&sync_delete(
            &mut core,
            "absent",
            &[Value::Integer(1)],
            &prov(1, 2),
        ));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 2);
    }

    #[test]
    fn empty_keys_frame_admits_and_commits_its_sequence() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);

        let result = ack(&sync_delete(&mut core, SINGLE, &[], &prov(1, 1)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 1);
        assert_eq!(live_rows(&core, SINGLE), 1);
    }

    #[test]
    fn stale_epoch_sync_delete_is_fenced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &single_schema(),
            vec![single_row(1), single_row(2)],
        );
        ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(3, 1),
        ));

        let result = ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(2)],
            &prov(2, 2),
        ));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Fenced));
        assert_eq!(
            live_rows(&core, SINGLE),
            1,
            "a fenced frame deletes nothing"
        );
    }

    #[test]
    fn sequence_gap_holds_the_frame() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(&mut core, SINGLE, &single_schema(), vec![single_row(1)]);

        let result = ack(&sync_delete(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(1, 3),
        ));
        assert_eq!(
            result.outcome,
            SyncOutcome::Ack(AckStatus::Gap { expected: 1 })
        );
        assert_eq!(live_rows(&core, SINGLE), 1);
    }

    #[test]
    fn sync_truncate_is_gated_like_a_delete() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &single_schema(),
            vec![single_row(1), single_row(2)],
        );

        let result = ack(&sync_truncate(&mut core, SINGLE, &prov(2, 1)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 1);
        assert_eq!(live_rows(&core, SINGLE), 0);

        seed(&mut core, SINGLE, &single_schema(), vec![single_row(3)]);
        let result = ack(&sync_truncate(&mut core, SINGLE, &prov(2, 1)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Duplicate));
        let result = ack(&sync_truncate(&mut core, SINGLE, &prov(1, 2)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Fenced));
        assert_eq!(
            live_rows(&core, SINGLE),
            1,
            "no gated truncate removes a row"
        );

        // A truncate of a collection this core never wrote still commits.
        let result = ack(&sync_truncate(&mut core, "absent", &prov(2, 2)));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(result.applied_seq, 2);
    }

    #[test]
    fn composite_key_sync_delete_removes_only_its_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            COMPOSITE,
            &composite_schema(),
            vec![composite_row("eu", 1), composite_row("us", 1)],
        );

        let result = ack(&sync_delete(
            &mut core,
            COMPOSITE,
            &[composite_key("eu", 1)],
            &prov(1, 1),
        ));
        assert_eq!(result.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(live_rows(&core, COMPOSITE), 1);
    }

    #[test]
    fn composite_key_of_the_wrong_shape_is_refused_and_consumes_its_sequence() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            COMPOSITE,
            &composite_schema(),
            vec![composite_row("eu", 1)],
        );

        let response = sync_delete(&mut core, COMPOSITE, &[Value::Integer(1)], &prov(1, 1));
        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::SyncRejected { applied_seq: 1, .. })
            ),
            "{:?}",
            response.error_code
        );
        assert_eq!(live_rows(&core, COMPOSITE), 1);
    }

    #[test]
    fn composite_key_sql_delete_removes_the_matching_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            COMPOSITE,
            &composite_schema(),
            vec![composite_row("eu", 1), composite_row("us", 1)],
        );

        let filter = |field: &str, value: Value| crate::bridge::scan_filter::ScanFilter {
            field: field.to_string(),
            op: nodedb_query::scan_filter::FilterOp::Eq,
            value,
            clauses: Vec::new(),
            expr: None,
        };
        let filters = vec![
            filter("region", Value::String("eu".into())),
            filter("id", Value::Integer(1)),
        ];
        let filter_bytes = zerompk::to_msgpack_vec(&filters).expect("encode filters");
        let task = make_default_task();
        let response = core.execute_columnar_delete(
            &task,
            ColumnarDml {
                collection: COMPOSITE,
                filter_bytes: &filter_bytes,
                system_from: None,
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
            },
            None,
            None,
        );
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(live_rows(&core, COMPOSITE), 1);

        let response = core.execute_columnar_resolved_delete(
            &task,
            crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                collection: COMPOSITE,
                pks: &[composite_key("us", 1)],
                system_from: None,
                returning: None,
                rls_filters: &[],
            },
            None,
        );
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(live_rows(&core, COMPOSITE), 0);
    }

    #[test]
    fn single_key_sql_delete_is_unchanged() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &single_schema(),
            vec![single_row(1), single_row(2)],
        );
        let task = make_default_task();
        let response = core.execute_columnar_resolved_delete(
            &task,
            crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                collection: SINGLE,
                pks: &[Value::Integer(2)],
                system_from: None,
                returning: None,
                rls_filters: &[],
            },
            None,
        );
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        assert_eq!(live_rows(&core, SINGLE), 1);
        let missing = core.execute_columnar_resolved_delete(
            &task,
            crate::data::executor::handlers::columnar_resolved_mutation::ColumnarResolvedDelete {
                collection: SINGLE,
                pks: &[Value::Integer(2)],
                system_from: None,
                returning: None,
                rls_filters: &[],
            },
            None,
        );
        assert_eq!(
            missing.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired),
            "the SQL path keeps its drift check"
        );
    }

    fn owner_schema() -> Vec<u8> {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("owner", ColumnType::String),
        ])
        .expect("schema");
        zerompk::to_msgpack_vec(&schema).expect("encode schema")
    }

    fn owner_row(id: i64, owner: &str) -> Value {
        Value::Object(HashMap::from([
            ("id".to_string(), Value::Integer(id)),
            ("owner".to_string(), Value::String(owner.to_string())),
        ]))
    }

    fn owner_write_check(owner: &str) -> RlsWriteCheck {
        let filter = crate::bridge::scan_filter::ScanFilter {
            field: "owner".into(),
            op: nodedb_query::scan_filter::FilterOp::Eq,
            value: Value::String(owner.into()),
            clauses: Vec::new(),
            expr: None,
        };
        RlsWriteCheck::from_injected(zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter"))
    }

    #[test]
    fn sync_delete_enforces_rls_pre_image_per_row_and_fails_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        seed(
            &mut core,
            SINGLE,
            &owner_schema(),
            vec![owner_row(1, "alice"), owner_row(2, "bob")],
        );

        let check = owner_write_check("alice");

        // Uninjected check must fail closed before deleting.
        let pending = sync_delete_with_check(
            &mut core,
            SINGLE,
            &[Value::Integer(1)],
            &prov(1, 1),
            RlsWriteCheck::pending_injection(),
        );
        assert_eq!(pending.status, Status::Error);
        assert!(matches!(
            pending.error_code.as_deref(),
            Some(ErrorCode::Internal { .. })
        ));
        assert_eq!(live_rows(&core, SINGLE), 2);

        // Mixed batch containing a row owned by 'bob' must reject the entire frame without deleting 'alice'.
        let rejected = sync_delete_with_check(
            &mut core,
            SINGLE,
            &[Value::Integer(1), Value::Integer(2)],
            &prov(1, 1),
            check.clone(),
        );
        assert_eq!(rejected.status, Status::Error);
        assert!(matches!(
            rejected.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                applied_seq: 1,
                violation: ViolationType::RlsPolicyViolation { .. },
                ..
            })
        ));
        assert_eq!(
            live_rows(&core, SINGLE),
            2,
            "rejected sync delete batch must leave every row intact"
        );

        // Next seq targeting only 'alice' succeeds.
        let ok =
            sync_delete_with_check(&mut core, SINGLE, &[Value::Integer(1)], &prov(1, 2), check);
        let res = ack(&ok);
        assert_eq!(res.outcome, SyncOutcome::Ack(AckStatus::Applied));
        assert_eq!(res.applied_seq, 2);
        assert_eq!(live_rows(&core, SINGLE), 1);
    }
}
