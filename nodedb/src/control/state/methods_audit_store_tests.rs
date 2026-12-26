use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create audit store test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("audit-store.wal"))
            .expect("open audit store test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct audit store state");
    (state, directory)
}

fn record(state: &SharedState, prefix: &str, count: usize) {
    for i in 0..count {
        state.audit_record(
            AuditEvent::AdminAction,
            None,
            "test",
            &format!("{prefix}-{i}"),
        );
    }
}

fn chain_verdict(state: &SharedState) -> Option<u64> {
    state
        .verify_audit_chain(1, u64::MAX)
        .expect("read audit chain")
        .0
        .broken_at
}

/// A long scan never holds up a flush, and the entries that flush moves and
/// prunes do not disturb the verdict.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_runs_beside_a_chain_verification() {
    use std::time::{Duration, Instant};

    use crate::fail_point::{FailAction, FailGuard};

    let (state, _dir) = test_state();
    record(&state, "persisted", 3);
    assert!(state.flush_audit_log(), "the first rows reach the catalog");
    record(&state, "buffered", 3);
    let _pause = FailGuard::install(
        "audit::verify::after_snapshot",
        FailAction::Sleep(Duration::from_secs(2)),
    );
    let verifier = {
        let state = Arc::clone(&state);
        tokio::task::spawn_blocking(move || chain_verdict(&state))
    };
    tokio::time::sleep(Duration::from_millis(500)).await;

    let started = Instant::now();
    let flusher = {
        let state = Arc::clone(&state);
        tokio::task::spawn_blocking(move || {
            let committed = state.flush_audit_log();
            state.prune_audit_by_count(2);
            committed
        })
    };
    assert!(flusher.await.expect("flush task"), "the flush commits");
    assert!(
        started.elapsed() < Duration::from_millis(1000),
        "the flush waited for the verification scan"
    );
    assert_eq!(verifier.await.expect("verify task"), None);
}

/// A reader with a limit keeps only that many entries of a long WAL-only range.
#[tokio::test]
async fn a_limit_bounds_the_wal_only_read() {
    use crate::control::security::audit::HARD_BOUND_MULTIPLE;

    let (state, _dir) = test_state();
    assert!(state.flush_audit_log(), "the buffer starts empty");
    state.lock_audit().set_flush_bound(1);
    state
        .lock_audit()
        .flush_control()
        .inject_catalog_fault(true);
    record(&state, "row", HARD_BOUND_MULTIPLE + 40);

    let newest = state
        .wal_only_entries(3, |entry| entry.detail.starts_with("row-"))
        .expect("read the WAL-only range");
    let last_seq = state.lock_audit().last_seq();
    assert_eq!(
        newest.iter().map(|e| e.seq).collect::<Vec<_>>(),
        vec![last_seq - 2, last_seq - 1, last_seq],
        "only the newest entries stay"
    );

    let only_even = state
        .wal_only_entries(usize::MAX, |entry| entry.seq % 2 == 0)
        .expect("read the WAL-only range");
    assert!(only_even.iter().all(|entry| entry.seq % 2 == 0));
    assert_eq!(only_even.len(), 20, "the filter runs during the scan");

    let all = state
        .recent_audit_entries(5, |_| true)
        .expect("read the log");
    assert_eq!(all.len(), 5);
    assert_eq!(all.last().map(|e| e.seq), Some(last_seq));
}

/// The streaming verifier reads the WAL-only range and reports a range correctly.
#[tokio::test]
async fn chain_verification_covers_the_wal_only_range() {
    use crate::control::security::audit::HARD_BOUND_MULTIPLE;

    let (state, _dir) = test_state();
    assert!(state.flush_audit_log(), "the buffer starts empty");
    record(&state, "persisted", 3);
    assert!(state.flush_audit_log());
    state.lock_audit().set_flush_bound(1);
    let control = state.lock_audit().flush_control();
    control.inject_catalog_fault(true);
    record(&state, "row", HARD_BOUND_MULTIPLE + 5);
    assert!(state.lock_audit().wal_only().is_some());

    let last_seq = state.lock_audit().last_seq();
    let (report, last_in_range) = state.verify_audit_chain(1, u64::MAX).expect("verify");
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, last_seq);
    assert_eq!(last_in_range, Some(last_seq));

    let (partial, last_in_range) = state.verify_audit_chain(2, 4).expect("verify");
    assert_eq!(partial.broken_at, None);
    assert_eq!(partial.checked, 3);
    assert_eq!(last_in_range, Some(4));

    // The scan released the gate, so a flush can run.
    control.inject_catalog_fault(false);
    assert!(state.flush_audit_log());
    assert_eq!(chain_verdict(&state), None);
}

#[tokio::test]
async fn chain_stays_valid_across_flushes() {
    let (state, _dir) = test_state();
    record(&state, "before", 5);
    assert_eq!(chain_verdict(&state), None);
    state.flush_audit_log();
    assert_eq!(
        chain_verdict(&state),
        None,
        "a flush must not break the chain"
    );
    record(&state, "after", 3);
    assert_eq!(
        chain_verdict(&state),
        None,
        "the buffer must link to the catalog"
    );
    state.flush_audit_log();
    assert_eq!(chain_verdict(&state), None);
}

#[tokio::test]
async fn count_prune_keeps_the_chain_anchored() {
    let (state, _dir) = test_state();
    record(&state, "old", 10);
    state.flush_audit_log();
    state.prune_audit_by_count(4);
    let catalog = state.credentials.catalog();
    assert_eq!(catalog.audit_entry_count().expect("count"), 4);
    assert_eq!(
        chain_verdict(&state),
        None,
        "a pruned head must stay anchored"
    );

    // The table is within the cap, so a second pass records no new checkpoint.
    state.prune_audit_by_count(4);
    assert_eq!(catalog.audit_entry_count().expect("count"), 4);

    record(&state, "new", 3);
    state.flush_audit_log();
    state.prune_audit_by_count(4);
    assert_eq!(chain_verdict(&state), None);
}

#[tokio::test]
async fn age_prune_keeps_the_chain_anchored() {
    let (state, _dir) = test_state();
    record(&state, "old", 6);
    state.flush_audit_log();
    // A zero-day window makes every persisted entry older than the cutoff.
    state.prune_audit_by_age(0);
    assert_eq!(chain_verdict(&state), None);
    record(&state, "new", 2);
    assert_eq!(chain_verdict(&state), None);
}

#[tokio::test]
async fn tampered_persisted_row_is_reported() {
    let (state, _dir) = test_state();
    record(&state, "row", 5);
    state.flush_audit_log();
    let catalog = state.credentials.catalog();
    let mut rows = catalog
        .load_recent_audit_entries(usize::MAX, |_| true)
        .expect("read rows");
    let target = rows.len() / 2;
    let tampered_seq = rows[target].seq;
    rows[target].detail = "tampered".to_string();
    catalog
        .append_audit_entries(&rows[target..=target])
        .expect("overwrite row");
    assert_eq!(
        chain_verdict(&state),
        Some(tampered_seq + 1),
        "the link after the altered row must fail"
    );
}

/// Run a flush executor on its own thread until `stop` is set, as the flush task does.
fn spawn_executor(
    state: &Arc<SharedState>,
    stop: &Arc<std::sync::atomic::AtomicBool>,
) -> std::thread::JoinHandle<()> {
    let state = Arc::clone(state);
    let stop = Arc::clone(stop);
    let control = state.lock_audit().flush_control();
    control.attach_executor();
    std::thread::spawn(move || {
        while !stop.load(std::sync::atomic::Ordering::Acquire) {
            if control.take_flush_request() {
                state.flush_audit_log();
            } else {
                std::thread::yield_now();
            }
        }
        control.detach_executor();
    })
}

#[tokio::test]
async fn burst_past_the_bound_loses_nothing() {
    let (state, _dir) = test_state();
    state.lock_audit().set_flush_bound(4);
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let executor = spawn_executor(&state, &stop);

    let first_seq = state.lock_audit().last_seq() + 1;
    record(&state, "central", 50);
    for i in 0..50 {
        state.lock_audit().record(
            AuditEvent::AdminAction,
            None,
            "test",
            &format!("direct-{i}"),
        );
    }
    let last_seq = state.lock_audit().last_seq();
    assert!(
        state
            .credentials
            .catalog()
            .audit_entry_count()
            .expect("count")
            > 0,
        "backpressure must have the executor flush during the burst"
    );

    stop.store(true, std::sync::atomic::Ordering::Release);
    executor.join().expect("executor thread");

    let in_burst = |e: &AuditEntry| (first_seq..=last_seq).contains(&e.seq);
    let seqs: Vec<u64> = state
        .recent_audit_entries(usize::MAX, in_burst)
        .expect("read burst")
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(seqs, (first_seq..=last_seq).collect::<Vec<_>>());

    state.flush_audit_log();
    let persisted = state
        .credentials
        .catalog()
        .load_recent_audit_entries(usize::MAX, in_burst)
        .expect("read persisted burst");
    assert_eq!(
        persisted.len(),
        seqs.len(),
        "every burst entry must reach the catalog"
    );
    assert_eq!(chain_verdict(&state), None);
}

fn event_key(lsn: u64) -> crate::event::sink_ledger::SinkEventKey {
    crate::event::sink_ledger::SinkEventKey {
        core: 0,
        lsn,
        occurrence: 0,
        delete: false,
        collection: "orders".into(),
        row_kind: 0,
        row: format!("o-{lsn}"),
    }
}

fn record_dml(state: &SharedState, lsn: u64) {
    let detail = format!(
        "INSERT orders:o-{lsn} lsn={lsn}{}",
        crate::event::sink_ledger::audit::detail_suffix(&event_key(lsn))
    );
    state.audit_record(AuditEvent::DmlAudit, None, "alice", &detail);
}

#[tokio::test]
async fn redelivery_above_the_floor_stays_deduplicated() {
    use crate::event::sink_ledger::AuditedKeys;

    let (state, _dir) = test_state();
    // Old rows and some rows above the floor reach the catalog.
    for lsn in 1..=500 {
        record_dml(&state, lsn);
    }
    state.flush_audit_log();
    // Newer rows stay in the buffer.
    for lsn in 501..=510 {
        record_dml(&state, lsn);
    }

    let floor = 495;
    let above = state.dml_audits_above(&[floor]).expect("read DML audits");
    assert_eq!(above.len(), 15, "only rows above the floor are read");

    let audited = AuditedKeys::from_entries(above.iter(), |_| floor);
    assert!(
        audited.contains(&event_key(498)),
        "a persisted row above the floor dedups"
    );
    assert!(
        audited.contains(&event_key(505)),
        "a buffered row above the floor dedups"
    );
    assert!(
        !audited.contains(&event_key(400)),
        "a row at or below the floor is not loaded"
    );
}

fn wal_seqs(state: &SharedState) -> Vec<u64> {
    state
        .wal
        .recover_audit_entries()
        .expect("recover audit WAL")
        .iter()
        .map(|(_, bytes)| {
            zerompk::from_msgpack::<AuditEntry>(bytes)
                .expect("decode audit WAL record")
                .seq
        })
        .collect()
}

#[tokio::test]
async fn flush_truncates_the_wal_and_a_crash_still_restores_everything() {
    let (state, _dir) = test_state();
    record(&state, "old", 5);
    state.flush_audit_log();
    assert!(
        wal_seqs(&state).is_empty(),
        "the WAL must drop every record the catalog holds"
    );

    record(&state, "new", 3);
    let buffered: Vec<u64> = state.lock_audit().all().iter().map(|e| e.seq).collect();
    assert_eq!(
        wal_seqs(&state),
        buffered,
        "the WAL must hold only unflushed records"
    );

    // A crash loses the buffer. The catalog and the WAL survive it.
    let all_seqs: Vec<u64> = state
        .recent_audit_entries(usize::MAX, |_| true)
        .expect("read audit")
        .iter()
        .map(|e| e.seq)
        .collect();
    let catalog = state.credentials.catalog();
    crate::control::security::audit::restore_audit_log(catalog, &state.wal).expect("boot restore");
    let restored: Vec<u64> = catalog
        .load_recent_audit_entries(usize::MAX, |_| true)
        .expect("read catalog")
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(
        restored, all_seqs,
        "every entry must survive a crash after truncation"
    );
    assert!(
        wal_seqs(&state).is_empty(),
        "boot restore drops what it committed"
    );
}

/// A flush that cannot start, as when it waits on a transaction the recorder holds.
/// The recorder must return after the bounded wait, and every entry must stay buffered.
#[tokio::test]
async fn stuck_executor_never_blocks_a_recorder_past_the_wait() {
    let (state, _dir) = test_state();
    let control = {
        let mut log = state.lock_audit();
        log.set_flush_bound(1);
        log.flush_control()
    };
    control.attach_executor();
    control.set_backpressure_wait(std::time::Duration::from_millis(20));

    let first_seq = state.lock_audit().last_seq() + 1;
    let started = std::time::Instant::now();
    record(&state, "stuck", 5);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "each wait must end at its bound"
    );
    let last_seq = state.lock_audit().last_seq();
    let buffered = state
        .lock_audit()
        .all()
        .iter()
        .filter(|e| (first_seq..=last_seq).contains(&e.seq))
        .count();
    assert_eq!(
        buffered, 5,
        "a timed-out wait must keep every entry buffered"
    );
    control.detach_executor();
}

/// A flush that failed releases no waiter, and it reports the failure to the executor.
#[tokio::test]
async fn a_failed_flush_releases_no_waiter() {
    let (state, _dir) = test_state();
    let control = state.lock_audit().flush_control();
    control.attach_executor();
    control.set_backpressure_wait(std::time::Duration::from_millis(300));
    record(&state, "row", 1);
    control.inject_catalog_fault(true);

    let waiter = {
        let control = Arc::clone(&control);
        std::thread::spawn(move || control.await_flush())
    };
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(
        !state.flush_audit_log(),
        "the flush must report the failure"
    );
    assert!(
        !waiter.join().expect("waiter thread"),
        "a failed flush must leave the waiter to its time bound"
    );
    assert_eq!(state.lock_audit().len(), 1, "the entry stays buffered");

    control.inject_catalog_fault(false);
    control.set_backpressure_wait(std::time::Duration::from_secs(30));
    let waiter = {
        let control = Arc::clone(&control);
        std::thread::spawn(move || control.await_flush())
    };
    // A commit made before the waiter starts its wait does not count, so commit until it ends.
    while !waiter.is_finished() {
        assert!(state.flush_audit_log(), "the catalog is back");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(
        waiter.join().expect("waiter thread"),
        "a committed flush releases the waiter"
    );
    control.detach_executor();
}

/// A catalog that stays down bounds the buffer. Later entries stay in the WAL, and readers
/// and the chain still see them. The catalog takes them all once it is back.
#[tokio::test]
async fn a_full_buffer_spills_to_the_wal_and_loses_nothing() {
    use crate::control::security::audit::HARD_BOUND_MULTIPLE;

    let (state, _dir) = test_state();
    assert!(state.flush_audit_log(), "the buffer starts empty");
    state.lock_audit().set_flush_bound(2);
    let control = state.lock_audit().flush_control();
    control.inject_catalog_fault(true);
    let total = 2 * HARD_BOUND_MULTIPLE + 5;
    let first_seq = state.lock_audit().last_seq() + 1;

    record(&state, "row", total);
    assert!(!state.flush_audit_log(), "the catalog refuses the flush");

    assert_eq!(
        state.lock_audit().len(),
        2 * HARD_BOUND_MULTIPLE,
        "the buffer stays at its hard bound"
    );
    let last_seq = state.lock_audit().last_seq();
    let in_run = |e: &AuditEntry| (first_seq..=last_seq).contains(&e.seq);
    let seen = state
        .recent_audit_entries(usize::MAX, in_run)
        .expect("read audit");
    assert_eq!(seen.len(), total, "a reader sees the WAL-only entries");
    assert_eq!(chain_verdict(&state), None);

    control.inject_catalog_fault(false);
    assert!(state.flush_audit_log(), "the catalog is back");
    assert_eq!(state.lock_audit().wal_only(), None);
    assert!(state.lock_audit().is_empty());
    let persisted = state
        .credentials
        .catalog()
        .load_recent_audit_entries(usize::MAX, in_run)
        .expect("read catalog");
    assert_eq!(persisted.len(), total, "the catalog holds every entry");
    assert_eq!(chain_verdict(&state), None);

    record(&state, "after", 3);
    assert_eq!(
        state.lock_audit().len(),
        3,
        "the buffer takes entries again"
    );
    assert_eq!(chain_verdict(&state), None);
}

/// The flush path records its checkpoint without waiting, so a prune past the bound cannot stall.
#[tokio::test]
async fn prune_past_the_bound_does_not_wait_on_itself() {
    let (state, _dir) = test_state();
    record(&state, "old", 6);
    state.flush_audit_log();
    let control = {
        let mut log = state.lock_audit();
        log.set_flush_bound(1);
        log.flush_control()
    };
    control.attach_executor();
    control.set_backpressure_wait(std::time::Duration::from_secs(30));
    let started = std::time::Instant::now();
    state.prune_audit_by_count(2);
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the checkpoint record must not wait for a flush"
    );
    control.detach_executor();
    assert_eq!(chain_verdict(&state), None);
}

/// A malformed audit WAL record does not stop the flush. The flush records a
/// quarantine row that holds the record bytes, then commits the range.
#[tokio::test]
async fn malformed_audit_wal_record_is_quarantined_and_flush_continues() {
    use crate::control::security::audit::HARD_BOUND_MULTIPLE;

    const CORRUPT: &[u8] = b"\xff\xffnot-a-valid-audit-entry";

    let (state, _dir) = test_state();
    assert!(state.flush_audit_log(), "the buffer starts empty");
    state.lock_audit().set_flush_bound(1);
    let control = state.lock_audit().flush_control();
    control.inject_catalog_fault(true);

    // Spill entries into the WAL-only range.
    record(&state, "before-corrupt", HARD_BOUND_MULTIPLE + 5);
    assert!(state.lock_audit().wal_only().is_some());

    // Inject a malformed AuditEntry payload directly into the audit WAL.
    state
        .wal
        .append_audit_durable(CORRUPT, 7)
        .expect("append corrupt audit WAL record");

    control.inject_catalog_fault(false);
    assert!(
        state.flush_audit_log(),
        "one malformed record must not stop every later flush"
    );
    // The quarantine row joins the WAL-only range, so the next flush commits it.
    assert!(state.flush_audit_log());
    assert!(
        state.lock_audit().wal_only().is_none(),
        "the WAL-only range is committed"
    );

    let quarantined = state
        .recent_audit_entries(10, |entry| {
            entry.event == AuditEvent::AuditRecordQuarantined
        })
        .expect("read audit entries");
    assert_eq!(
        quarantined.len(),
        1,
        "one quarantine row per malformed record"
    );
    assert!(
        quarantined[0].detail.contains(&hex::encode(CORRUPT)),
        "the quarantine row holds the record bytes: {}",
        quarantined[0].detail
    );
    assert!(quarantined[0].detail.contains("data_lsn 7"));
}
