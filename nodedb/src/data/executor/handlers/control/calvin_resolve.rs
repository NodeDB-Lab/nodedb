// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::CalvinResolve` handler: resolve a staged Calvin transaction's
//! write plans into the parts of one replayable redo, WITHOUT mutating base.
//!
//! Resolves through `CoreLoop::resolve_into_cursor`, as the session resolve
//! of `MetaOp::ResolveTxnPart` does, but sources its plans and tenant scope
//! from Calvin's own staging state instead of a session transaction's: the
//! plans buffered in `commit_pending` under `(epoch, position, vshard)` (by
//! [`CoreLoop::execute_calvin_execute_static`]) and the per-core
//! `txn_overlays` / `graph_txn_overlays` entries staged under the
//! corresponding synthetic `TxnId` (by
//! [`CoreLoop::stage_calvin_overlay`][super::calvin_overlay_stage]). The
//! slice's parts go into the synthetic transaction's resolve spill file,
//! which the staged state's teardown removes with its spill directory.
//!
//! The answer is a [`CalvinResolvedPart`]: one part, and on part `0` the
//! reply the staged plans decided, as a
//! [`nodedb_physical::physical_plan::CalvinReplySpec`].

use nodedb_physical::physical_plan::{CalvinReplySpec, CalvinResolvedPart};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::commit_pending::StagedPlans;
use crate::data::executor::handlers::transaction::resolve::PartRequest;
use crate::data::executor::task::ExecutionTask;

use super::calvin_txn_id::calvin_synthetic_txn_id;

/// One `CalvinResolve` request.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct CalvinPartRequest {
    pub(in crate::data::executor) epoch: u64,
    pub(in crate::data::executor) position: u32,
    pub(in crate::data::executor) part: u32,
    pub(in crate::data::executor) max_part_bytes: u64,
}

impl CoreLoop {
    /// Answer one `CalvinResolve` request with a [`CalvinResolvedPart`].
    ///
    /// Part `0` resolves the Calvin transaction staged under
    /// `(epoch, position)` on this vshard into its resolve spill file,
    /// without touching any base engine, and answers the first part with the
    /// staged reply. A later part reads the slice's cursor.
    ///
    /// Errors (rather than silently dropping data or producing an empty
    /// record) when no `commit_pending` entry exists for
    /// `(epoch, position, vshard)` — the transaction was never staged (or was
    /// already installed/dropped), and there is nothing to resolve.
    ///
    /// `DocumentOp::BulkUpdate` / `BulkDelete` plans are staged into the
    /// overlay by `stage_calvin_overlay` (via the predicted-surrogate-set
    /// primitives in `calvin_overlay_stage_bulk`) the same as any other
    /// write, so no separate completeness check is needed here — a plan
    /// missing its required `ollp_predicted_surrogates` already failed loudly
    /// at staging time, before it could ever reach `commit_pending`.
    pub(in crate::data::executor) fn execute_calvin_resolve(
        &mut self,
        task: &ExecutionTask,
        request: CalvinPartRequest,
    ) -> Response {
        let answer = self.calvin_resolve_part(task, request).and_then(|part| {
            zerompk::to_msgpack_vec(&part).map_err(|error| ErrorCode::Internal {
                detail: format!(
                    "calvin resolve: encode part {} of epoch={} position={}: {error}",
                    request.part, request.epoch, request.position
                ),
            })
        });
        match answer {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(code) => self.response_error(task, code),
        }
    }

    fn calvin_resolve_part(
        &mut self,
        task: &ExecutionTask,
        request: CalvinPartRequest,
    ) -> Result<CalvinResolvedPart, ErrorCode> {
        let CalvinPartRequest {
            epoch,
            position,
            part,
            max_part_bytes,
        } = request;
        let vshard_id = task.request.vshard_id.as_u32();
        let synthetic_txn_id = calvin_synthetic_txn_id(epoch, position, vshard_id)?;
        if part > 0 {
            return Ok(CalvinResolvedPart {
                part: self.read_resolve_part(synthetic_txn_id, part)?,
                reply: None,
            });
        }

        // Clone the staged plans, the deterministic epoch anchor, and the
        // staged reply out of `commit_pending` so the `&mut self` resolve
        // call does not overlap the immutable borrow of the pending buffer.
        let Some(pending) = self
            .calvin
            .commit_pending
            .get(&(epoch, position, vshard_id))
        else {
            return Err(ErrorCode::Internal {
                detail: format!(
                    "calvin resolve: no staged commit for epoch={epoch} position={position} \
                     vshard={vshard_id} (must be staged via CalvinExecuteStatic before \
                     CalvinResolve)"
                ),
            });
        };
        let (tid, plans, epoch_system_ms, reply) = (
            pending.tenant_id.as_u64(),
            pending.plans.clone(),
            pending.epoch_system_ms,
            CalvinReplySpec::from(&pending.reply),
        );

        // Restore the epoch's deterministic time anchor around resolve. The
        // graph and document versions take the transaction's ordinal. Every
        // participant derives it from the same epoch instant and position, so
        // a cross-shard edge's two homes write one version key, and every
        // replica stamps the transaction's documents alike. The redo record
        // carries the stamps, so every install writes the same version key.
        // The local clock folds the ordinal in, so a later local write stamps
        // above it. Every attempt of the slice resolves the same parts.
        let txn_ordinal = nodedb_types::calvin_txn_ordinal(epoch_system_ms, position);
        self.hlc.update_from_remote(txn_ordinal);
        let prev_epoch_ms = self.epoch_system_ms;
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal = Some(txn_ordinal);
        let resolved = match &plans {
            StagedPlans::Inline(plans) => self.resolve_into_cursor(
                task,
                tid,
                PartRequest {
                    txn_id: synthetic_txn_id,
                    part: 0,
                    max_part_bytes,
                },
                plans,
            ),
            StagedPlans::Spilled { path } => self.resolve_spilled_into_cursor(
                task,
                tid,
                PartRequest {
                    txn_id: synthetic_txn_id,
                    part: 0,
                    max_part_bytes,
                },
                path,
            ),
        };
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        Ok(CalvinResolvedPart {
            part: resolved?,
            reply: Some(reply),
        })
    }

    /// Resolve the slice staged under `(epoch, position)` in one part, and
    /// decode it: the encoded record of its lists and the staged reply.
    #[cfg(test)]
    pub(in crate::data::executor) fn calvin_resolve_whole(
        &mut self,
        task: &ExecutionTask,
        epoch: u64,
        position: u32,
    ) -> Result<WholeResolved, ErrorCode> {
        let answer = self.calvin_resolve_part(
            task,
            CalvinPartRequest {
                epoch,
                position,
                part: 0,
                max_part_bytes: u64::MAX,
            },
        )?;
        if !answer.part.done {
            return Err(ErrorCode::Internal {
                detail: "a one-part resolve answered more parts".into(),
            });
        }
        let record = crate::wal::redo::frame::lists_record(&answer.part.bytes)?;
        let reply = answer.reply.ok_or_else(|| ErrorCode::Internal {
            detail: "part 0 carries no reply".into(),
        })?;
        Ok(WholeResolved {
            redo: record.to_bytes()?,
            reply,
        })
    }
}

/// A slice resolved in one part, as a test installs it.
#[cfg(test)]
pub(in crate::data::executor) struct WholeResolved {
    /// The encoded redo record of the slice's lists.
    pub redo: Vec<u8>,
    pub reply: CalvinReplySpec,
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, UpdateValue};
    use nodedb_types::QualifiedCollection;
    use nodedb_types::Surrogate;
    use nodedb_types::Value;

    use super::*;
    use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::data::executor::handlers::control::calvin::CalvinExecCtx;
    use crate::types::{DatabaseId, RequestId, TenantId, TraceId, VShardId};
    use crate::wal::RedoRecord;

    /// A minimal `ExecutionTask` homing to vShard 0, tenant 1, database
    /// DEFAULT, matching what the Calvin scheduler dispatches with (see
    /// `dispatch.rs`'s `DatabaseId::DEFAULT` for `CalvinExecuteStatic` /
    /// `CalvinDrop`; `CalvinResolve` must match).
    fn make_task() -> ExecutionTask {
        let plan = PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
            document_id: "y".into(),
            surrogate: None,
            pk_bytes: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        });

        let request = Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan,
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: crate::types::ReadConsistency::Strong,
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
        };
        ExecutionTask::new(request)
    }

    fn doc_value(field: &str, val: &str) -> Vec<u8> {
        let mut obj = std::collections::HashMap::new();
        obj.insert(field.to_string(), Value::String(val.into()));
        nodedb_types::value_to_msgpack(&Value::Object(obj)).unwrap()
    }

    fn point_insert_plan(collection: &str, document_id: &str, surrogate: u32) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            document_id: document_id.to_string(),
            value: doc_value("a", "1"),
            if_absent: false,
            surrogate: Surrogate::new(surrogate),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        })
    }

    fn bulk_delete_plan(
        collection: &str,
        ollp_predicted_surrogates: Option<Vec<u32>>,
    ) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters: Vec::new(),
            returning: None,
            ollp_predicted_surrogates,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        })
    }

    fn bulk_update_plan(
        collection: &str,
        updates: Vec<(String, UpdateValue)>,
        ollp_predicted_surrogates: Option<Vec<u32>>,
    ) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::BulkUpdate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters: Vec::new(),
            updates,
            returning: None,
            ollp_predicted_surrogates,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_time: Default::default(),
        })
    }

    /// Seed a row directly into base storage (bypassing Calvin staging), the
    /// pre-existing state the predicate-write staging tests below apply
    /// their predicted surrogate set against.
    fn seed_row(core: &mut CoreLoop, collection: &str, surrogate: u32, field: &str, val: &str) {
        let doc_id = nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate));
        let body = crate::data::executor::doc_format::canonicalize_document_for_storage(
            &doc_value(field, val),
        );
        core.sparse
            .put(
                DatabaseId::DEFAULT.as_u64(),
                1,
                collection,
                &doc_id,
                &body,
                core.bitemporal_ordinal(),
            )
            .expect("seed row");
    }

    /// Resolve the slice at `(epoch, position)` in one part.
    fn resolve(core: &mut CoreLoop, task: &ExecutionTask, epoch: u64, position: u32) -> Response {
        core.execute_calvin_resolve(
            task,
            CalvinPartRequest {
                epoch,
                position,
                part: 0,
                max_part_bytes: u64::MAX,
            },
        )
    }

    /// The answer a one-part resolve gave.
    fn resolved_part(resp: &Response) -> CalvinResolvedPart {
        let resolved: CalvinResolvedPart =
            zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode resolved answer");
        assert!(resolved.part.done, "a one-part resolve answers one part");
        resolved
    }

    /// The redo record a resolve answered with.
    fn resolved_record(resp: &Response) -> RedoRecord {
        crate::wal::redo::frame::lists_record(&resolved_part(resp).part.bytes)
            .expect("decode resolved lists")
    }

    /// The resolve answers the reply the stage decided, beside the record.
    #[test]
    fn a_resolve_answers_the_staged_reply() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        stage(
            &mut core,
            &task,
            2,
            0,
            &[point_insert_plan("orders", "o1", 7)],
        );
        let vshard_id = task.request.vshard_id.as_u32();
        let staged = CalvinReplySpec::from(
            &core
                .calvin
                .commit_pending
                .get(&(2, 0, vshard_id))
                .expect("staged commit")
                .reply,
        );

        let resp = resolve(&mut core, &task, 2, 0);

        assert_eq!(resp.status, Status::Ok, "resolve must succeed: {resp:?}");
        assert_eq!(resolved_part(&resp).reply, Some(staged));
        assert_eq!(resolved_record(&resp).ops.len(), 1);
    }

    fn stage(
        core: &mut CoreLoop,
        task: &ExecutionTask,
        epoch: u64,
        position: u32,
        plans: &[PhysicalPlan],
    ) {
        let ctx = CalvinExecCtx {
            epoch,
            position,
            epoch_system_ms: 0,
        };
        let resp = core.execute_calvin_execute_static(
            task,
            ctx,
            &TenantId::new(1),
            plans,
            crate::data::executor::handlers::control::calvin::CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(resp.status, Status::Ok, "staging must succeed: {resp:?}");
    }

    #[test]
    fn calvin_resolve_returns_redo_for_staged_point_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        stage(
            &mut core,
            &task,
            1,
            0,
            &[point_insert_plan("orders", "o1", 7)],
        );

        let resp = resolve(&mut core, &task, 1, 0);
        assert_eq!(resp.status, Status::Ok, "resolve must succeed: {resp:?}");

        let record = resolved_record(&resp);
        assert!(
            record.calvin_stamp.is_none(),
            "calvin_stamp is filled in by a later unit, not resolve itself"
        );
        assert_eq!(record.ops.len(), 1, "one staged document put");

        let put = crate::wal::DocumentPutRedo::decode(&record.ops[0].payload)
            .expect("decode document put sub-record");
        assert_eq!(put.collection, "orders");
        assert_eq!(put.document_id, "o1");
        assert_eq!(
            put.value,
            crate::data::executor::doc_format::canonicalize_document_for_storage(&doc_value(
                "a", "1"
            ))
        );
        assert!(put.provenance.is_none());
        assert_eq!(put.surrogate, 7);
        // A new row holds no version, so its version takes the transaction's
        // ordinal unraised. Every install writes that version key.
        assert_eq!(
            put.stamp.map(|stamp| stamp.sys_from),
            Some(nodedb_types::calvin_txn_ordinal(0, 0)),
            "the put carries the Calvin transaction's ordinal"
        );
    }

    /// Decode every `Delete` sub-record's surrogate out of a resolved redo.
    /// Every delete carries its tombstone's version key.
    fn deleted_surrogates(record: &RedoRecord) -> Vec<u32> {
        let mut out: Vec<u32> = record
            .ops
            .iter()
            .map(|op| {
                let delete = crate::wal::DocumentDeleteRedo::decode(&op.payload)
                    .expect("decode document delete sub-record");
                assert!(
                    delete.sys_from.is_some(),
                    "the delete carries its tombstone's version key"
                );
                delete.surrogate
            })
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn calvin_stages_bulk_delete_from_predicted_set() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        // Seed 3 rows; the empty predicate matches all three, as predicted.
        seed_row(&mut core, "orders", 10, "a", "1");
        seed_row(&mut core, "orders", 11, "a", "1");
        seed_row(&mut core, "orders", 12, "a", "1");

        stage(
            &mut core,
            &task,
            3,
            0,
            &[bulk_delete_plan("orders", Some(vec![10, 11, 12]))],
        );

        let resp = resolve(&mut core, &task, 3, 0);
        assert_eq!(resp.status, Status::Ok, "resolve must succeed: {resp:?}");
        let record = resolved_record(&resp);
        assert_eq!(
            record.ops.len(),
            3,
            "exactly one Delete sub-record per predicted surrogate"
        );
        assert_eq!(deleted_surrogates(&record), vec![10, 11, 12]);
    }

    #[test]
    fn calvin_bulk_delete_refuses_drift_from_predicted_set() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        // 3 rows match the empty (match-everything) predicate, but the plan
        // predicts only 2 of them. The stage refuses the drifted prediction
        // and stages nothing, so no stale redo exists to resolve.
        seed_row(&mut core, "orders", 20, "a", "1");
        seed_row(&mut core, "orders", 21, "a", "1");
        seed_row(&mut core, "orders", 22, "a", "1");

        let ctx = CalvinExecCtx {
            epoch: 4,
            position: 0,
            epoch_system_ms: 0,
        };
        let staged = core.execute_calvin_execute_static(
            &task,
            ctx,
            &TenantId::new(1),
            &[bulk_delete_plan("orders", Some(vec![20, 21]))],
            crate::data::executor::handlers::control::calvin::CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(staged.status, Status::Error);
        assert_eq!(
            staged.stage_vote,
            Some(crate::bridge::envelope::StageVote::PredictionDrift)
        );

        let resp = resolve(&mut core, &task, 4, 0);
        assert_eq!(
            resp.status,
            Status::Error,
            "a refused stage leaves nothing to resolve"
        );
    }

    #[test]
    fn calvin_stages_bulk_update_matches_execute_bulk_update() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        seed_row(&mut core, "orders", 30, "a", "1");
        seed_row(&mut core, "orders", 31, "a", "1");

        let literal = nodedb_types::json_to_msgpack(&serde_json::json!("2")).unwrap();
        let updates = vec![("a".to_string(), UpdateValue::Literal(literal))];

        stage(
            &mut core,
            &task,
            5,
            0,
            &[bulk_update_plan("orders", updates, Some(vec![30, 31]))],
        );

        let resp = resolve(&mut core, &task, 5, 0);
        assert_eq!(resp.status, Status::Ok, "resolve must succeed: {resp:?}");
        let record = resolved_record(&resp);
        assert_eq!(record.ops.len(), 2, "one Put sub-record per predicted row");

        // The expected post-image is the exact same decode -> apply -> encode
        // pipeline `execute_bulk_update` runs for a plain literal assignment
        // with no generated columns / strict schema in play.
        let expected = crate::data::executor::doc_format::encode_to_msgpack(&serde_json::json!({
            "a": "2"
        }));

        for op in &record.ops {
            let put = crate::wal::DocumentPutRedo::decode(&op.payload)
                .expect("decode document put sub-record");
            assert_eq!(
                put.value, expected,
                "post-image must match execute_bulk_update's transform"
            );
            assert!(put.stamp.is_some(), "the put carries its version key");
        }
    }

    #[test]
    fn calvin_bulk_missing_predicted_surrogates_errors() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        let ctx = CalvinExecCtx {
            epoch: 6,
            position: 0,
            epoch_system_ms: 0,
        };
        let resp = core.execute_calvin_execute_static(
            &task,
            ctx,
            &TenantId::new(1),
            &[bulk_delete_plan("orders", None)],
            crate::data::executor::handlers::control::calvin::CalvinSnapshot::NONE,
            &[],
        );
        assert_eq!(
            resp.status,
            Status::Error,
            "staging a Calvin bulk predicate write with no predicted surrogate \
             set must error loudly, never silently skip"
        );
    }

    #[test]
    fn calvin_resolve_missing_pending_errors() {
        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();

        let resp = resolve(&mut core, &task, 99, 0);
        assert_eq!(
            resp.status,
            Status::Error,
            "resolving an (epoch, position) that was never staged must error"
        );
    }

    #[test]
    fn a_calvin_columnar_upsert_resolves_to_the_merged_row_it_installs() {
        use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};
        use nodedb_types::columnar::{
            COLUMNAR_IMAGE_KIND, ColumnDef, ColumnType, ColumnarImageWalRecord, ColumnarSchema,
        };

        let dir = tempfile::tempdir().unwrap();
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_task();
        let schema = ColumnarSchema {
            columns: vec![
                ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
                ColumnDef::required("v", ColumnType::Int64),
            ],
            version: 1,
        };
        let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema);
        engine
            .insert_with_surrogate(
                &[Value::Integer(1), Value::Integer(10)],
                Surrogate::new(5),
                1,
            )
            .expect("seed base row");
        core.columnar_engines.insert(
            (DatabaseId::DEFAULT, TenantId::new(1), "m".to_string()),
            engine,
        );

        let mut submitted = std::collections::HashMap::new();
        submitted.insert("id".to_string(), Value::Integer(1));
        submitted.insert("v".to_string(), Value::Integer(20));
        let upsert = PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "m"),
            payload: nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(submitted)]))
                .expect("encode row"),
            format: "msgpack".to_string(),
            intent: ColumnarInsertIntent::Put,
            on_conflict_updates: vec![(
                "v".to_string(),
                UpdateValue::Literal(
                    nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("literal"),
                ),
            )],
            surrogates: vec![Surrogate::new(5)],
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        });
        stage(&mut core, &task, 6, 0, &[upsert]);

        let resp = resolve(&mut core, &task, 6, 0);
        assert_eq!(resp.status, Status::Ok, "resolve must succeed: {resp:?}");
        let record = resolved_record(&resp);
        let rows: Vec<_> = record
            .ops
            .iter()
            .filter_map(|op| {
                zerompk::from_msgpack::<ColumnarImageWalRecord>(&op.payload)
                    .ok()
                    .filter(|image| image.kind == COLUMNAR_IMAGE_KIND)
            })
            .flat_map(|image| image.rows)
            .collect();
        let inserted: Vec<_> = rows
            .iter()
            .filter(|row| !row.image_msgpack.is_empty())
            .collect();
        assert_eq!(inserted.len(), 1);
        let row =
            nodedb_types::value_from_msgpack(&inserted[0].image_msgpack).expect("decode image");
        let Value::Object(row) = row else {
            panic!("image is a column-name object: {row:?}");
        };
        assert_eq!(
            row.get("v"),
            Some(&Value::Integer(99)),
            "the redo carries the merged row, not the submitted one"
        );
    }

    /// A cross-shard edge insert runs on both endpoint homes. Each home
    /// resolves it on its own core, and both stamp the one version key the
    /// transaction's epoch instant and position decide, whatever each
    /// core's local clock reads.
    #[test]
    fn a_cross_shard_edge_resolves_to_one_version_key_on_both_homes() {
        use nodedb_physical::physical_plan::GraphOp;

        const EPOCH_MS: i64 = 1_700_000_000_000;
        let edge_put = PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
            src_id: "a".into(),
            label: "knows".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: b"{}".to_vec(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        });
        let homes = crate::types::RecordHomes::edge("a", "b");
        let mut version_keys = Vec::new();
        for home in [homes.owner(), homes.second()] {
            let dir = tempfile::tempdir().unwrap();
            let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
            // Each home's clock reads differently.
            core.hlc.update_from_remote(
                nodedb_types::calvin_txn_ordinal(EPOCH_MS, 3)
                    + i64::from(home.as_u32()) * 1_000_000_000,
            );
            let mut task = make_task();
            task.request.vshard_id = home;
            let ctx = CalvinExecCtx {
                epoch: 8,
                position: 3,
                epoch_system_ms: EPOCH_MS,
            };
            let staged = core.execute_calvin_execute_static(
                &task,
                ctx,
                &TenantId::new(1),
                std::slice::from_ref(&edge_put),
                crate::data::executor::handlers::control::calvin::CalvinSnapshot::NONE,
                &[],
            );
            assert_eq!(staged.status, Status::Ok, "staging: {staged:?}");
            let resp = resolve(&mut core, &task, 8, 3);
            assert_eq!(resp.status, Status::Ok, "resolve: {resp:?}");
            assert_eq!(
                core.apply_scope.calvin_txn_ordinal, None,
                "the resolve clears the transaction ordinal"
            );
            let record = resolved_record(&resp);
            let put = record
                .ops
                .iter()
                .find_map(|op| zerompk::from_msgpack::<crate::wal::EdgePutRedo>(&op.payload).ok())
                .expect("the resolve carries the edge put");
            version_keys.push(put.system_from);
        }
        assert_eq!(
            version_keys,
            vec![Some(nodedb_types::calvin_txn_ordinal(EPOCH_MS, 3)); 2],
            "both homes stamp the transaction's ordinal"
        );
    }
}
