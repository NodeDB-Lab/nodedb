use std::time::Duration;

use super::*;
use crate::bridge::dispatch::OutcomeFloor;
use crate::bridge::envelope::{ErrorCode, Payload, Status};
use crate::control::RequestTracker;
use crate::types::{DatabaseId, Lsn, RequestId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;

fn owner() -> RecordOwner {
    RecordOwner {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
    }
}

fn minted_record(wal: &Arc<WalManager>, floor: &Arc<OutcomeFloor>) -> (MintedRecords, Lsn) {
    let minted = MintedRecords::open(floor);
    let lsn = minted
        .appender(wal, NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            b"x",
        )
        .expect("append");
    (minted, lsn)
}

fn refusal(id: u64) -> Response {
    Response {
        request_id: RequestId::new(id),
        status: Status::Error,
        attempt: 1,
        partial: false,
        payload: Payload::empty(),
        watermark_lsn: Lsn::ZERO,
        error_code: Some(Box::new(ErrorCode::RejectedConstraint {
            constraint: "unique".into(),
            detail: "duplicate key".into(),
        })),
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

fn wait(wal: &Arc<WalManager>, deadline: Instant) -> OwnedWait {
    OwnedWait {
        wal: Arc::clone(wal),
        owner: owner(),
        final_refusal_key: 0,
        deadline: Some(deadline),
        collect: Collect::Merged {
            max_result_bytes: 1 << 20,
        },
        late: None,
        reservation: None,
    }
}

/// A write's ordinal reservation stays open past the caller's deadline,
/// until the final response arrives, and releases then.
#[tokio::test]
async fn the_reservation_releases_at_the_final_response() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(5));
    let (minted, _lsn) = minted_record(&wal, &floor);
    let reservations = crate::control::read_cut::OrdinalReservations::new();
    let (ordinal, reservation) = reservations.reserve_with(|| Some(7));
    let report = spawn_owned_wait(
        OwnedWait {
            reservation,
            ..wait(&wal, Instant::now() + Duration::from_millis(20))
        },
        rx,
        minted,
    );
    let outcome = report.recv().await.expect("report");
    assert!(matches!(outcome, OwnedResponse::DeadlineExceeded));
    assert!(
        reservations.blocking(ordinal.expect("drawn")).is_some(),
        "the write has not applied yet"
    );

    let mut ok = refusal(5);
    ok.status = Status::Ok;
    ok.error_code = None;
    assert!(tracker.complete(ok));
    let deadline = Instant::now() + Duration::from_secs(5);
    while reservations.blocking(7).is_some() {
        assert!(Instant::now() < deadline, "the reservation never released");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A final response that arrives after the deadline goes to the late
/// receiver, once the records closed from it.
#[tokio::test]
async fn a_late_final_response_is_forwarded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(3));
    let (minted, _lsn) = minted_record(&wal, &floor);
    let (late_tx, late_rx) = oneshot::channel();
    let report = spawn_owned_wait(
        OwnedWait {
            late: Some(late_tx),
            ..wait(&wal, Instant::now() + Duration::from_millis(20))
        },
        rx,
        minted,
    );
    let outcome = report.recv().await.expect("report");
    assert!(matches!(outcome, OwnedResponse::DeadlineExceeded));

    let mut ok = refusal(3);
    ok.status = Status::Ok;
    ok.error_code = None;
    assert!(tracker.complete(ok));
    let late = late_rx.await.expect("the late response is forwarded");
    assert_eq!(late.status, Status::Ok);
}

/// A committed write carries no deadline: its core never expires it, so
/// the wait reports the answer that arrives, however late, and never
/// `DeadlineExceeded`.
#[tokio::test]
async fn a_committed_write_waits_for_its_answer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(4));
    let (minted, _lsn) = minted_record(&wal, &floor);
    let report = spawn_owned_wait(
        OwnedWait {
            deadline: None,
            ..wait(&wal, Instant::now())
        },
        rx,
        minted,
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut ok = refusal(4);
    ok.status = Status::Ok;
    ok.error_code = None;
    assert!(tracker.complete(ok));
    let outcome = report.recv().await.expect("report");
    assert!(
        matches!(&outcome, OwnedResponse::Answered { response, .. } if response.status == Status::Ok),
        "a committed write reports its real answer"
    );
}

/// The caller future is dropped while it waits. The task still closes
/// the records from the refusal that arrives afterwards.
#[tokio::test]
async fn a_dropped_caller_still_closes_its_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let (minted, lsn) = minted_record(&wal, &floor);
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(1));
    let deadline = Instant::now() + Duration::from_secs(30);

    let caller = tokio::time::timeout(
        Duration::from_millis(10),
        spawn_owned_wait(wait(&wal, deadline), rx, minted).recv(),
    )
    .await;
    assert!(
        caller.is_err(),
        "the caller gave up before the core answered"
    );
    assert!(floor.floor() < lsn, "the window holds while the core works");

    assert!(tracker.complete(refusal(1)));
    for _ in 0..200 {
        if floor.floor() >= lsn {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(floor.floor() >= lsn, "the refusal closed the records");
    assert_eq!(floor.leaked_windows(), 0);
}

/// The deadline passes first. The caller hears it at once, and the task
/// closes the records from the final response that follows.
#[tokio::test]
async fn a_deadline_reports_at_once_and_the_records_close_later() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let (minted, lsn) = minted_record(&wal, &floor);
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(2));

    let outcome = spawn_owned_wait(wait(&wal, Instant::now()), rx, minted)
        .recv()
        .await
        .expect("report");
    assert!(matches!(outcome, OwnedResponse::DeadlineExceeded));
    assert!(floor.floor() < lsn);

    assert!(tracker.complete(refusal(2)));
    for _ in 0..200 {
        if floor.floor() >= lsn {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(floor.floor() >= lsn);
}

/// The report is dropped before anyone polls it. The task owns the
/// records from the spawn, so the answer still settles them, once.
#[tokio::test]
async fn a_report_dropped_unpolled_still_settles_the_records_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let floor = OutcomeFloor::new();
    let (minted, lsn) = minted_record(&wal, &floor);
    let tracker = RequestTracker::new();
    let rx = tracker.register(RequestId::new(3));
    let deadline = Instant::now() + Duration::from_secs(30);

    drop(spawn_owned_wait(wait(&wal, deadline), rx, minted));
    assert!(floor.floor() < lsn, "the window holds while the core works");

    let mut applied = refusal(3);
    applied.status = Status::Ok;
    applied.error_code = None;
    assert!(tracker.complete(applied));
    for _ in 0..200 {
        if floor.floor() >= lsn {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(floor.floor() >= lsn, "the answer settled the records");
    wal.sync().expect("sync");
    let replayed: Vec<u64> = wal
        .replay()
        .expect("replay")
        .iter()
        .map(|record| record.header.lsn)
        .collect();
    assert!(replayed.contains(&lsn.as_u64()), "no marker names it");
    assert_eq!(floor.leaked_windows(), 0);
    assert_eq!(floor.held_windows(), 0);
}
