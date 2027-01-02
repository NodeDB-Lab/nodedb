use super::*;
use std::time::Duration;

fn check_at(deadline: Instant) -> DeadlineCheck {
    DeadlineCheck {
        deadline: Some(deadline),
        cancel_flag: None,
        countdown: Cell::new(1),
        tripped: Cell::new(false),
        cancelled_by_user: Cell::new(false),
    }
}

#[test]
fn first_strided_call_reads_the_clock() {
    let check = check_at(Instant::now() - Duration::from_millis(1));
    assert!(check.expired(), "an already-passed deadline trips on row 1");
}

#[test]
fn live_deadline_never_trips() {
    let check = check_at(Instant::now() + Duration::from_secs(3600));
    for _ in 0..(STRIDE * 3) {
        assert!(!check.expired());
    }
    assert!(!check.tripped());
}

#[test]
fn trip_latches() {
    let check = check_at(Instant::now() - Duration::from_millis(1));
    assert!(check.expired_now());
    assert!(check.tripped(), "the latch survives without a clock read");
    assert!(check.expired());
}

fn past_deadline_task(admission: crate::bridge::envelope::Admission) -> ExecutionTask {
    use crate::bridge::envelope::{PhysicalPlan, Priority, Request};
    use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
    use nodedb_physical::physical_plan::MetaOp;
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Meta(MetaOp::Cancel {
            target_request_id: RequestId::new(7),
        }),
        deadline: Instant::now() - Duration::from_secs(1),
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
        admission,
    })
}

#[test]
fn already_ordered_work_never_trips_past_its_deadline() {
    let task = past_deadline_task(crate::bridge::envelope::Admission::Exempt(
        crate::bridge::envelope::ExemptReason::AlreadyOrdered,
    ));
    let check = DeadlineCheck::for_task(&task);
    assert!(!check.expired_now());
    for _ in 0..(STRIDE * 3) {
        assert!(!check.expired());
    }
    assert!(!check.tripped());
}

#[test]
fn admitted_work_trips_past_its_deadline() {
    let task = past_deadline_task(crate::bridge::envelope::Admission::Admitted);
    let check = DeadlineCheck::for_task(&task);
    assert!(check.expired());
    assert!(check.tripped());
}

#[test]
fn stride_bounds_clock_reads() {
    // A live deadline leaves the countdown mid-stride after one call, which
    // is what makes the per-row cost a decrement rather than a clock read.
    let check = check_at(Instant::now() + Duration::from_secs(3600));
    assert!(!check.expired());
    assert_eq!(check.countdown.get(), STRIDE);
    assert!(!check.expired());
    assert_eq!(check.countdown.get(), STRIDE - 1);
}

#[test]
fn cancel_flag_trips_before_deadline_and_reports_query_cancelled() {
    let flag = Arc::new(AtomicBool::new(false));
    let mut task = past_deadline_task(crate::bridge::envelope::Admission::Admitted);
    task.request.deadline = Instant::now() + Duration::from_secs(3600);
    task.cancel_flag = Some(Arc::clone(&flag));

    let check = DeadlineCheck::for_task(&task);
    assert!(!check.expired_now());
    flag.store(true, Ordering::Relaxed);
    assert!(check.expired_now());
    assert!(check.tripped());
    assert_eq!(check.error_code(), ErrorCode::QueryCancelled);
}

#[test]
fn already_ordered_ignores_cancel_flag() {
    let flag = Arc::new(AtomicBool::new(true));
    let task = ExecutionTask::with_cancel_flag(
        past_deadline_task(crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::AlreadyOrdered,
        ))
        .request,
        Some(flag),
    );
    let check = DeadlineCheck::for_task(&task);
    assert!(!check.expired_now());
    assert!(!check.tripped());
    assert_eq!(check.error_code(), ErrorCode::DeadlineExceeded);
}
