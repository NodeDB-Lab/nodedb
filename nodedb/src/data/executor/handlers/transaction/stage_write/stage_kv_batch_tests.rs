use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::*;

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

#[test]
fn staged_update_if_present_replies_with_the_affected_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_task();
    let entries = vec![(b"absent".to_vec(), b"v".to_vec())];
    let surrogates = [Surrogate::new(1)];
    let resp = core.stage_kv_batch_put(
        &task,
        StageKvBatch {
            tid: 1,
            txn_id: TxnId::new(1),
            collection: "cache",
            entries: &entries,
            surrogates: &surrogates,
            entry_ttls_ms: &[],
            intent: &KvBatchIntent::UpdateIfPresent,
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let payload = resp.payload.as_bytes();
    assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "affected").is_some());
    assert!(nodedb_query::msgpack_scan::extract_field(payload, 0, "inserted").is_none());
}
