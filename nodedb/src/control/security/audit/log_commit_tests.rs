use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Barrier, Condvar};
use std::time::Duration;

use super::*;
use crate::control::security::audit::{AuditAuth, AuditEvent};
use crate::wal::WalManager;

fn input<'a>(detail: &'a str, auth: &'a AuditAuth) -> AuditRecordInput<'a> {
    AuditRecordInput {
        event: AuditEvent::AdminAction,
        tenant_id: None,
        database_id: None,
        source: "test",
        detail,
        auth,
    }
}

/// Recorders in the group-commit test.
const RECORDERS: usize = 32;

/// The real audit WAL, with every sync held until `expected` entries are appended.
///
/// Each recorder appends under the audit lock and syncs after releasing it.
/// So the gate opens only when every recorder staged before any sync ran.
struct AppendGatedSink {
    wal: Arc<WalManager>,
    expected: usize,
    appended: Mutex<usize>,
    all_appended: Condvar,
}

impl AuditWalSink for AppendGatedSink {
    fn append_batch(&self, entries: &[AuditEntry]) -> crate::Result<Vec<u64>> {
        let positions = AuditWalSink::append_batch(&*self.wal, entries)?;
        let mut appended = self.appended.lock().unwrap_or_else(|p| p.into_inner());
        *appended += entries.len();
        self.all_appended.notify_all();
        Ok(positions)
    }

    fn sync_through(&self, position: u64) -> crate::Result<()> {
        let appended = self.appended.lock().unwrap_or_else(|p| p.into_inner());
        let (appended, _) = self
            .all_appended
            .wait_timeout_while(appended, Duration::from_secs(30), |appended| {
                *appended < self.expected
            })
            .unwrap_or_else(|p| p.into_inner());
        if *appended < self.expected {
            return Err(crate::Error::Internal {
                detail: format!(
                    "only {} of {} recorders appended within 30s; a sync wait holds the audit lock",
                    *appended, self.expected
                ),
            });
        }
        drop(appended);
        AuditWalSink::sync_through(&*self.wal, position)
    }

    fn truncate_through(&self, position: u64) -> crate::Result<()> {
        AuditWalSink::truncate_through(&*self.wal, position)
    }
}

#[test]
fn concurrent_recorders_share_fsyncs_and_keep_seq_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("group.wal")).expect("WAL"));
    let sink = Arc::new(AppendGatedSink {
        wal: Arc::clone(&wal),
        expected: RECORDERS,
        appended: Mutex::new(0),
        all_appended: Condvar::new(),
    });
    let audit = Arc::new(Mutex::new(AuditLog::new(1_000)));
    lock_audit_log(&audit).set_wal_sink(sink as Arc<dyn AuditWalSink>);
    let syncs_before = wal.audit_sync_count();
    let start = Arc::new(Barrier::new(RECORDERS));

    let threads: Vec<_> = (0..RECORDERS)
        .map(|i| {
            let (audit, start) = (Arc::clone(&audit), Arc::clone(&start));
            std::thread::spawn(move || {
                let auth = AuditAuth::default();
                let detail = format!("thread-{i}");
                start.wait();
                record_batch_concurrent(&audit, [input(&detail, &auth)])
            })
        })
        .collect();
    for thread in threads {
        thread.join().expect("recorder thread").expect("durable");
    }

    // The first leader syncs every record appended so far, which is all of them.
    // Every other recorder finds its LSN covered and issues no sync.
    let syncs = wal.audit_sync_count() - syncs_before;
    assert_eq!(
        syncs, 1,
        "{RECORDERS} recorders staged before any sync must share one fsync, saw {syncs}"
    );
    let log = lock_audit_log(&audit);
    let published: Vec<u64> = log.all().iter().map(|e| e.seq).collect();
    assert_eq!(
        published,
        (1..=RECORDERS as u64).collect::<Vec<u64>>(),
        "every entry is published once"
    );
    drop(log);
    let wal_seqs: Vec<u64> = wal
        .recover_audit_entries()
        .expect("recover")
        .iter()
        .map(|(_, bytes)| {
            zerompk::from_msgpack::<AuditEntry>(bytes)
                .expect("decode")
                .seq
        })
        .collect();
    assert_eq!(wal_seqs, published, "WAL order equals seq order");
}

/// Fails every sync.
struct FailingSink;

impl AuditWalSink for FailingSink {
    fn append_batch(&self, entries: &[AuditEntry]) -> crate::Result<Vec<u64>> {
        Ok(entries.iter().map(|entry| entry.seq).collect())
    }

    fn sync_through(&self, _position: u64) -> crate::Result<()> {
        Err(crate::Error::Internal {
            detail: "injected fsync error".into(),
        })
    }

    fn truncate_through(&self, _position: u64) -> crate::Result<()> {
        Ok(())
    }
}

#[test]
fn a_sync_error_reaches_every_recorder() {
    let audit = Arc::new(Mutex::new(AuditLog::new(1_000)));
    lock_audit_log(&audit).set_wal_sink(Arc::new(FailingSink) as Arc<dyn AuditWalSink>);
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let audit = Arc::clone(&audit);
            std::thread::spawn(move || {
                let auth = AuditAuth::default();
                let detail = format!("fail-{i}");
                record_batch_concurrent(&audit, [input(&detail, &auth)])
            })
        })
        .collect();
    for thread in threads {
        assert!(
            thread.join().expect("recorder thread").is_err(),
            "no recorder may report success after a failed sync"
        );
    }
}

/// Holds every sync until the gate opens, so a test can look at the log meanwhile.
struct GatedSink {
    open: Mutex<bool>,
    opened: Condvar,
    waiting: AtomicBool,
}

impl AuditWalSink for GatedSink {
    fn append_batch(&self, entries: &[AuditEntry]) -> crate::Result<Vec<u64>> {
        Ok(entries.iter().map(|entry| entry.seq).collect())
    }

    fn sync_through(&self, _position: u64) -> crate::Result<()> {
        self.waiting.store(true, Ordering::Release);
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        while !*open {
            open = self.opened.wait(open).unwrap_or_else(|p| p.into_inner());
        }
        Ok(())
    }

    fn truncate_through(&self, _position: u64) -> crate::Result<()> {
        Ok(())
    }
}

/// A burst of records on every worker of a multi-thread runtime leaves a worker free.
///
/// The sink holds each record for longer than the spawned probe needs to run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sync_wait_leaves_the_worker_free() {
    let sink = Arc::new(GatedSink {
        open: Mutex::new(false),
        opened: Condvar::new(),
        waiting: AtomicBool::new(false),
    });
    let audit = Arc::new(Mutex::new(AuditLog::new(1_000)));
    lock_audit_log(&audit).set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);

    let recorders: Vec<_> = (0..4)
        .map(|i| {
            let audit = Arc::clone(&audit);
            tokio::spawn(async move {
                let auth = AuditAuth::default();
                let detail = format!("worker-{i}");
                record_batch_concurrent(&audit, [input(&detail, &auth)])
            })
        })
        .collect();
    tokio::time::timeout(Duration::from_secs(10), async {
        while !sink.waiting.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a recorder reaches the sync");

    // Every recorder waits in its sync. A task spawned now still runs.
    let probe = tokio::spawn(async { tokio::task::yield_now().await });
    tokio::time::timeout(Duration::from_secs(10), probe)
        .await
        .expect("a waiting recorder must not hold up the worker")
        .expect("probe task");

    *sink.open.lock().expect("gate") = true;
    sink.opened.notify_all();
    for recorder in recorders {
        recorder.await.expect("recorder task").expect("durable");
    }
}

#[test]
fn readers_never_see_an_entry_before_its_sync() {
    let sink = Arc::new(GatedSink {
        open: Mutex::new(false),
        opened: Condvar::new(),
        waiting: AtomicBool::new(false),
    });
    let audit = Arc::new(Mutex::new(AuditLog::new(1_000)));
    lock_audit_log(&audit).set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);

    let recorder = {
        let audit = Arc::clone(&audit);
        std::thread::spawn(move || {
            let auth = AuditAuth::default();
            record_batch_concurrent(&audit, [input("gated", &auth)])
        })
    };
    while !sink.waiting.load(Ordering::Acquire) {
        std::thread::sleep(Duration::from_millis(1));
    }

    // The sync is in flight, and the audit lock is free: the recorder released it.
    {
        let log = audit
            .try_lock()
            .expect("the audit lock must be free during the sync");
        assert!(log.all().is_empty(), "a staged entry is not visible");
        assert_eq!(
            log.last_seq(),
            0,
            "the published tail does not move before the sync"
        );
    }

    *sink.open.lock().expect("gate") = true;
    sink.opened.notify_all();
    assert_eq!(
        recorder.join().expect("recorder thread").expect("durable"),
        vec![1]
    );
    let log = lock_audit_log(&audit);
    assert_eq!(log.all().len(), 1, "the entry is published once durable");
    assert_eq!(log.last_seq(), 1);
}
