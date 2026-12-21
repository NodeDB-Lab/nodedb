use super::*;
use crate::bridge::envelope::{PhysicalPlan, Priority};
use crate::types::{DatabaseId, ReadConsistency, TenantId, TraceId, VShardId};
use nodedb_physical::physical_plan::MetaOp;
use std::time::{Duration, Instant};

fn request_with_wal_lsn(wal_lsn: Option<Lsn>) -> Request {
    Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Meta(MetaOp::Cancel {
            target_request_id: RequestId::new(7),
        }),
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
        wal_lsn,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::Read,
        ),
    }
}

#[test]
fn new_copies_request_wal_lsn_onto_task() {
    // The request envelope is the only Control->Data channel for the
    // allocated write LSN: `ExecutionTask::new` must copy it so the apply
    // chokepoints can note the committed write.
    let lsn = Lsn::new(4242);
    let task = ExecutionTask::new(request_with_wal_lsn(Some(lsn)));
    assert_eq!(task.wal_lsn(), Some(lsn));
}

fn past_deadline_task(admission: crate::bridge::envelope::Admission) -> ExecutionTask {
    ExecutionTask::new(Request {
        deadline: Instant::now() - Duration::from_secs(1),
        admission,
        ..request_with_wal_lsn(None)
    })
}

#[test]
fn already_ordered_task_past_its_deadline_is_not_expired() {
    let task = past_deadline_task(crate::bridge::envelope::Admission::Exempt(
        crate::bridge::envelope::ExemptReason::AlreadyOrdered,
    ));
    assert!(!task.is_expired());
}

#[test]
fn admitted_or_read_task_past_its_deadline_is_expired() {
    let admitted = past_deadline_task(crate::bridge::envelope::Admission::Admitted);
    assert!(admitted.is_expired());
    let read = past_deadline_task(crate::bridge::envelope::Admission::Exempt(
        crate::bridge::envelope::ExemptReason::Read,
    ));
    assert!(read.is_expired());
}

#[test]
fn new_leaves_wal_lsn_none_for_reads() {
    let task = ExecutionTask::new(request_with_wal_lsn(None));
    assert_eq!(task.wal_lsn(), None);
}

#[test]
fn new_copies_request_resolved_now_ms_onto_task() {
    let mut request = request_with_wal_lsn(Some(Lsn::new(1)));
    request.resolved_now_ms = Some(1_000);
    let task = ExecutionTask::new(request);
    assert_eq!(task.resolved_now_ms(), Some(1_000));
}

#[test]
fn with_wal_lsn_leaves_resolved_now_ms_none() {
    let task = ExecutionTask::with_wal_lsn(request_with_wal_lsn(None), Some(Lsn::new(5)));
    assert_eq!(task.resolved_now_ms(), None);
}
