// SPDX-License-Identifier: BUSL-1.1

//! `CoreLoop` fixtures shared by the write-note tests and by other
//! executor test modules (`make_core_with_dir` / `make_default_task` are
//! `pub` for exactly that reason).

use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate, TenantId};

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{PhysicalPlan, Priority, Request, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::point::put::PointPutExec;
use crate::data::executor::task::ExecutionTask;
use crate::types::{Lsn, ReadConsistency, RequestId, TraceId, VShardId};

pub(crate) fn make_core() -> (
    CoreLoop,
    nodedb_bridge::buffer::Producer<BridgeRequest>,
    nodedb_bridge::buffer::Consumer<BridgeResponse>,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().unwrap();
    let (core, req_tx, resp_rx) = make_core_with_dir(dir.path());
    (core, req_tx, resp_rx, dir)
}

pub fn make_core_with_dir(
    dir: &std::path::Path,
) -> (
    CoreLoop,
    nodedb_bridge::buffer::Producer<BridgeRequest>,
    nodedb_bridge::buffer::Consumer<BridgeResponse>,
) {
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .unwrap();
    (core, req_tx, resp_rx)
}

fn point_get() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        document_id: "y".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    })
}

pub(crate) fn make_request(plan: PhysicalPlan) -> Request {
    Request {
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
        admission: crate::bridge::envelope::Admission::Admitted,
    }
}

/// A minimal `ExecutionTask` (DEFAULT database/tenant, vShard 0, no WAL LSN)
/// for handler unit tests that only read `request.database_id`. The carried
/// plan is inert: edge/point handlers take their parameters directly.
pub fn make_default_task() -> ExecutionTask {
    ExecutionTask::new(make_request(point_get()))
}

/// Declare `text_fields` as the full-text fields of `collection` in database
/// DEFAULT under tenant `tid`.
///
/// A config the core already holds keeps every other value. Otherwise the
/// collection gets a default schemaless config. Every field is indexed and
/// readable, as a ready index declares it.
pub(crate) fn declare_text_fields(
    core: &mut CoreLoop,
    tid: u64,
    collection: &str,
    text_fields: &[&str],
) {
    let fields: Vec<String> = text_fields.iter().map(|f| f.to_string()).collect();
    core.doc_configs
        .entry((
            DatabaseId::DEFAULT,
            TenantId::new(tid),
            collection.to_string(),
        ))
        .or_insert_with(|| crate::engine::document::store::CollectionConfig::new(collection))
        .text_fields = nodedb_physical::physical_plan::TextFieldSet::all_readable(fields);
}

/// A `{k: v}` document body: a standard MessagePack map.
pub(crate) fn doc_value(k: &str, v: &str) -> Vec<u8> {
    let mut obj = std::collections::HashMap::new();
    obj.insert(k.to_string(), nodedb_types::Value::String(v.into()));
    nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(obj)).unwrap()
}

/// An `ExecutionTask` carrying WAL LSN `lsn` and applying no data-group
/// entry: tenant 1, database DEFAULT, vShard 0.
pub(crate) fn wal_task(lsn: u64) -> ExecutionTask {
    ExecutionTask::with_wal_lsn(make_request(point_get()), Some(Lsn::new(lsn)))
}

/// An `ExecutionTask` homing to `vshard_id`, carrying no WAL LSN.
pub(crate) fn task_with_vshard(vshard_id: VShardId) -> ExecutionTask {
    ExecutionTask::new(Request {
        vshard_id,
        ..make_request(point_get())
    })
}

/// Put `{a: value}` as document `document_id` of `collection` under `task`.
pub(crate) fn point_put(
    core: &mut CoreLoop,
    task: &ExecutionTask,
    collection: &str,
    document_id: &str,
    surrogate: u32,
    value: &str,
) -> Response {
    core.execute_point_put(
        task,
        PointPutExec {
            tid: 1,
            collection,
            document_id,
            surrogate: Surrogate::new(surrogate),
            value: &doc_value("a", value),
            returning: None,
            rls_filters: &[],
            resolved_sum_targets: &[],
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        },
    )
}

/// A name a settled record's database does not write stops nothing: the LSN
/// applies, and the core stays up.
#[test]
fn a_misnamed_collection_of_a_settled_record_does_not_fail_stop_the_core() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let lsn = Lsn::new(9);
    core.note_settled_collection(
        DatabaseId::new(7),
        TenantId::new(1),
        "bare_name",
        super::keys::WriteStamp {
            vshard: VShardId::new(1),
            lsn,
        },
    )
    .expect("the record stays applied");
    assert_eq!(core.watermark, lsn);
    assert!(!core.is_fail_stopped());
}

/// A name the database writes takes the usual note.
#[test]
fn a_well_named_collection_of_a_settled_record_notes_as_usual() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let lsn = Lsn::new(9);
    core.note_settled_collection(
        DatabaseId::new(7),
        TenantId::new(1),
        "7/named",
        super::keys::WriteStamp {
            vshard: VShardId::new(1),
            lsn,
        },
    )
    .expect("the note lands");
    assert_eq!(core.watermark, lsn);
}
