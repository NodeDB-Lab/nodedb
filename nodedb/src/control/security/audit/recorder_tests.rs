use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use super::*;

fn no_after_batch() -> AfterBatch {
    Arc::new(|| {})
}

/// A batch callback that appends each record's detail to `recorded`, then marks it durable.
fn collecting(recorded: &Arc<Mutex<Vec<String>>>) -> RecordBatch {
    let recorded = Arc::clone(recorded);
    Arc::new(move |batch: &[PendingAudit], commit: &BatchCommit| {
        let mut recorded = recorded.lock().unwrap_or_else(|p| p.into_inner());
        recorded.extend(batch.iter().map(|record| record.detail.clone()));
        commit.mark_staged(recorded.len() as u64);
        commit.mark_durable();
        true
    })
}

fn pending(i: usize) -> PendingAudit {
    PendingAudit {
        event: AuditEvent::DmlAudit,
        tenant_id: None,
        database_id: None,
        source: "test".into(),
        detail: format!("record-{i}"),
    }
}

#[tokio::test]
async fn full_channel_waits_without_blocking_and_loses_nothing() {
    // The gate holds the recorder inside its first batch, so the channel fills.
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
    let record: RecordBatch = {
        let gate = Arc::clone(&gate);
        let inner = collecting(&recorded);
        Arc::new(move |batch: &[PendingAudit], commit: &BatchCommit| {
            let (open, opened) = &*gate;
            let mut open = open.lock().unwrap_or_else(|p| p.into_inner());
            while !*open {
                open = opened.wait(open).unwrap_or_else(|p| p.into_inner());
            }
            drop(open);
            inner(batch, commit)
        })
    };
    let recorder = Arc::new(AuditRecorder::spawn(1, record, no_after_batch()));

    let senders: Vec<_> = (0..8)
        .map(|i| {
            let recorder = Arc::clone(&recorder);
            tokio::spawn(async move { recorder.record(vec![pending(i)]).await })
        })
        .collect();

    // With the recorder held and the channel full, the runtime still runs other work.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        senders.iter().all(|s| !s.is_finished()),
        "no sender gets an answer before its record is recorded"
    );

    let (open, opened) = &*gate;
    *open.lock().expect("gate") = true;
    opened.notify_all();
    for sender in senders {
        assert_eq!(sender.await.expect("sender task"), Ok(()));
    }
    let mut details = recorded.lock().expect("recorded").clone();
    details.sort();
    let mut expected: Vec<String> = (0..8).map(|i| format!("record-{i}")).collect();
    expected.sort();
    assert_eq!(details, expected, "every record is recorded exactly once");
}

#[tokio::test]
async fn refused_batch_comes_back_to_the_sender() {
    let recorder = AuditRecorder::spawn(
        4,
        Arc::new(|_batch: &[PendingAudit], _commit: &BatchCommit| false),
        no_after_batch(),
    );
    let back = recorder.record(vec![pending(1), pending(2)]).await;
    assert_eq!(
        back,
        Err(RecordFailure::Unrecorded(vec![pending(1), pending(2)]))
    );
}

/// A batch whose WAL sync failed is not durable, and it never comes back to be recorded twice.
#[tokio::test]
async fn staged_batch_with_no_durable_mark_is_not_durable() {
    let after = Arc::new(AtomicUsize::new(0));
    let runs = Arc::clone(&after);
    let recorder = AuditRecorder::spawn(
        4,
        Arc::new(|_batch: &[PendingAudit], commit: &BatchCommit| {
            commit.mark_staged(7);
            true
        }),
        Arc::new(move || {
            runs.fetch_add(1, Ordering::AcqRel);
        }),
    );
    let answer = recorder.record(vec![pending(1)]).await;
    assert_eq!(answer, Err(RecordFailure::NotDurable { through_seq: 7 }));
    assert_eq!(after.load(Ordering::Acquire), 1, "a staged batch waits");
}

#[tokio::test]
async fn panic_before_commit_returns_the_whole_batch() {
    let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
    let panicked = Arc::new(AtomicBool::new(false));
    let record: RecordBatch = {
        let inner = collecting(&recorded);
        let panicked = Arc::clone(&panicked);
        Arc::new(move |batch: &[PendingAudit], commit: &BatchCommit| {
            // The first call dies before the batch reaches the log, as a WAL panic does.
            if !panicked.swap(true, Ordering::AcqRel) {
                panic!("injected recorder panic before the sync");
            }
            inner(batch, commit)
        })
    };
    let recorder = AuditRecorder::spawn(4, record, no_after_batch());

    let back = match recorder.record((0..5).map(pending).collect()).await {
        Err(RecordFailure::Unrecorded(back)) => back,
        other => panic!("the panic must stop the batch: {other:?}"),
    };
    assert_eq!(back, (0..5).map(pending).collect::<Vec<_>>());

    // The caller records the returned batch, as `hold_audits` does.
    assert_eq!(recorder.record(back).await, Ok(()));
    let details = recorded.lock().expect("recorded").clone();
    let expected: Vec<String> = (0..5).map(|i| format!("record-{i}")).collect();
    assert_eq!(
        details, expected,
        "each record is recorded exactly once, in order"
    );
}

#[tokio::test]
async fn panic_after_durable_returns_nothing() {
    let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
    let record: RecordBatch = {
        let inner = collecting(&recorded);
        Arc::new(move |batch: &[PendingAudit], commit: &BatchCommit| {
            inner(batch, commit);
            // A later step, such as export, dies after the batch is durable.
            panic!("injected recorder panic after the sync");
        })
    };
    let recorder = AuditRecorder::spawn(4, record, no_after_batch());
    assert_eq!(recorder.record((0..3).map(pending).collect()).await, Ok(()));
    assert_eq!(recorded.lock().expect("recorded").len(), 3);
}

/// A panic in the sync wait leaves a staged batch. It must not read as durable.
#[tokio::test]
async fn panic_before_the_sync_returns_is_not_durable() {
    let record: RecordBatch = Arc::new(|_batch: &[PendingAudit], commit: &BatchCommit| {
        commit.mark_staged(3);
        panic!("injected recorder panic in the sync");
    });
    let recorder = AuditRecorder::spawn(4, record, no_after_batch());
    assert_eq!(
        recorder.record(vec![pending(1)]).await,
        Err(RecordFailure::NotDurable { through_seq: 3 })
    );
}

#[tokio::test]
async fn after_batch_runs_once_per_batch() {
    let runs = Arc::new(AtomicUsize::new(0));
    let after: AfterBatch = {
        let runs = Arc::clone(&runs);
        Arc::new(move || {
            runs.fetch_add(1, Ordering::AcqRel);
        })
    };
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let recorder = AuditRecorder::spawn(4, collecting(&recorded), after);
    assert_eq!(recorder.record((0..3).map(pending).collect()).await, Ok(()));
    assert_eq!(runs.load(Ordering::Acquire), 1);
}
