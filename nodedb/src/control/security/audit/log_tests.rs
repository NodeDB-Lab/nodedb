use super::*;
use crate::control::security::audit::entry::hash_entry;

#[test]
fn empty_log() {
    let log = AuditLog::new(100);
    assert!(log.is_empty());
    assert_eq!(log.total_recorded(), 0);
}

#[test]
fn record_and_query() {
    let mut log = AuditLog::new(100);

    log.record(
        AuditEvent::AuthSuccess,
        Some(TenantId::new(1)),
        "10.0.0.1",
        "user login",
    );
    log.record(
        AuditEvent::AuthFailure,
        Some(TenantId::new(2)),
        "10.0.0.2",
        "bad password",
    );
    log.record(
        AuditEvent::AuthSuccess,
        Some(TenantId::new(1)),
        "10.0.0.1",
        "api key auth",
    );

    assert_eq!(log.len(), 3);
    assert_eq!(log.total_recorded(), 3);

    let successes = log.query_by_event(&AuditEvent::AuthSuccess);
    assert_eq!(successes.len(), 2);

    let tenant1 = log.query_by_tenant(TenantId::new(1));
    assert_eq!(tenant1.len(), 2);

    let tenant2 = log.query_by_tenant(TenantId::new(2));
    assert_eq!(tenant2.len(), 1);
}

#[test]
fn sequence_numbers_monotonic() {
    let mut log = AuditLog::new(100);
    let s1 = log.record(AuditEvent::AuthSuccess, None, "src", "");
    let s2 = log.record(AuditEvent::AuthFailure, None, "src", "");
    let s3 = log.record(AuditEvent::AdminAction, None, "src", "");
    assert_eq!(s1, 1);
    assert_eq!(s2, 2);
    assert_eq!(s3, 3);
}

#[test]
fn since_query() {
    let mut log = AuditLog::new(100);
    log.record(AuditEvent::AuthSuccess, None, "src", "a");
    log.record(AuditEvent::AuthFailure, None, "src", "b");
    log.record(AuditEvent::AdminAction, None, "src", "c");

    let since2 = log.since(2);
    assert_eq!(since2.len(), 2);
    assert_eq!(since2[0].detail, "b");
    assert_eq!(since2[1].detail, "c");
}

#[test]
fn bound_requests_flush_and_never_drops() {
    let mut log = AuditLog::new(3);
    let total = 3 * BACKPRESSURE_MULTIPLE + 1;
    for i in 0..total {
        log.record(AuditEvent::AuthSuccess, None, "src", &format!("entry-{i}"));
    }

    assert_eq!(
        log.len(),
        total,
        "the buffer must keep every unpersisted entry"
    );
    assert_eq!(log.total_recorded(), total as u64);
    assert_eq!(log.all()[0].detail, "entry-0");
    assert!(log.needs_backpressure());
    assert!(
        log.flush_control().take_flush_request(),
        "reaching the bound must request a flush"
    );

    let through_seq = log.last_seq();
    log.evict_persisted(through_seq);
    assert!(!log.needs_backpressure());
}

/// Captures every appended seq, and fails the append for one chosen seq.
struct RecordingSink {
    appended: std::sync::Mutex<Vec<u64>>,
    fail_seq: u64,
}

impl AuditWalSink for RecordingSink {
    fn append_batch(&self, entries: &[AuditEntry]) -> crate::Result<Vec<u64>> {
        if entries.iter().any(|entry| entry.seq == self.fail_seq) {
            return Err(crate::Error::Internal {
                detail: "injected audit WAL error".into(),
            });
        }
        self.appended
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(entries.iter().map(|entry| entry.seq));
        // The position is the seq times 10, so a test can tell the two apart.
        Ok(entries.iter().map(|entry| entry.seq * 10).collect())
    }

    fn sync_through(&self, _position: u64) -> crate::Result<()> {
        Ok(())
    }

    fn truncate_through(&self, _position: u64) -> crate::Result<()> {
        Ok(())
    }
}

/// Counts `sync_through` calls, one per sync.
#[derive(Default)]
struct SyncCountingSink {
    syncs: std::sync::atomic::AtomicUsize,
    appended: std::sync::atomic::AtomicUsize,
    panic_on_append: bool,
}

impl AuditWalSink for SyncCountingSink {
    fn append_batch(&self, entries: &[AuditEntry]) -> crate::Result<Vec<u64>> {
        if self.panic_on_append {
            panic!("injected audit WAL panic");
        }
        self.appended
            .fetch_add(entries.len(), std::sync::atomic::Ordering::SeqCst);
        Ok(entries.iter().map(|entry| entry.seq).collect())
    }

    fn sync_through(&self, _position: u64) -> crate::Result<()> {
        self.syncs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    fn truncate_through(&self, _position: u64) -> crate::Result<()> {
        Ok(())
    }
}

fn batch_inputs<'a>(
    details: &'a [String],
    auth: &'a AuditAuth,
) -> impl Iterator<Item = AuditRecordInput<'a>> {
    details.iter().map(move |detail| AuditRecordInput {
        event: AuditEvent::DmlAudit,
        tenant_id: None,
        database_id: None,
        source: "batch",
        detail,
        auth,
    })
}

#[test]
fn a_64_entry_batch_issues_one_sync() {
    let sink = Arc::new(SyncCountingSink::default());
    let mut log = AuditLog::new(1_000);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    let details: Vec<String> = (0..64).map(|i| format!("dml-{i}")).collect();
    let auth = AuditAuth::default();

    let seqs = log
        .record_batch_durable(batch_inputs(&details, &auth))
        .expect("record batch");

    assert_eq!(
        seqs,
        (1..=64).collect::<Vec<u64>>(),
        "seq order follows input order"
    );
    assert_eq!(sink.syncs.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(sink.appended.load(std::sync::atomic::Ordering::SeqCst), 64);
    let entries = log.all();
    for pair in entries.iter().collect::<Vec<_>>().windows(2) {
        assert_eq!(
            pair[1].prev_hash,
            hash_entry(pair[0]),
            "the batch stays chained"
        );
    }
    assert_eq!(log.last_hash(), hash_entry(&entries[63]));
}

#[test]
fn a_sink_panic_leaves_the_log_untouched() {
    let mut log = AuditLog::new(1_000);
    log.record(AuditEvent::AdminAction, None, "src", "before");
    let (last_seq, last_hash) = (log.last_seq(), log.last_hash().to_string());
    log.set_wal_sink(Arc::new(SyncCountingSink {
        panic_on_append: true,
        ..SyncCountingSink::default()
    }) as Arc<dyn AuditWalSink>);
    let details: Vec<String> = (0..3).map(|i| format!("dml-{i}")).collect();
    let auth = AuditAuth::default();

    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        log.record_batch_durable(batch_inputs(&details, &auth))
    }));

    assert!(outcome.is_err(), "the sink panic must propagate");
    assert_eq!(log.len(), 1, "no entry of the batch is buffered");
    assert_eq!(log.last_seq(), last_seq, "no seq of the batch is consumed");
    assert_eq!(log.last_hash(), last_hash);
}

#[test]
fn eviction_reports_the_highest_committed_wal_position() {
    let sink = Arc::new(RecordingSink {
        appended: std::sync::Mutex::new(Vec::new()),
        fail_seq: u64::MAX,
    });
    let mut log = AuditLog::new(100);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    for detail in ["a", "b", "c"] {
        log.record(AuditEvent::AdminAction, None, "src", detail);
    }
    assert_eq!(log.evict_persisted(2), Some(20));
    assert_eq!(log.evict_persisted(2), None, "nothing new is committed");
    assert_eq!(log.evict_persisted(3), Some(30));
}

#[test]
fn every_record_method_appends_to_the_wal_sink() {
    let sink = Arc::new(RecordingSink {
        appended: std::sync::Mutex::new(Vec::new()),
        fail_seq: u64::MAX,
    });
    let mut log = AuditLog::new(100);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    log.record(AuditEvent::AdminAction, None, "src", "record");
    log.record_with_database(AuditEvent::DatabaseCreated, None, None, "src", "db");
    log.record_with_auth(
        AuditEvent::AuthzDenied,
        None,
        None,
        "src",
        "auth",
        &AuditAuth::default(),
    );
    let durable = log.record_with_auth_durable(
        AuditEvent::DdlChange,
        None,
        None,
        "src",
        "durable",
        &AuditAuth::default(),
    );
    assert_eq!(durable.ok(), Some(4));
    assert_eq!(*sink.appended.lock().unwrap(), vec![1, 2, 3, 4]);
}

#[test]
fn wal_error_keeps_the_entry_buffered_and_reaches_a_durable_caller() {
    let sink = Arc::new(RecordingSink {
        appended: std::sync::Mutex::new(Vec::new()),
        fail_seq: 2,
    });
    let mut log = AuditLog::new(100);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    log.record(AuditEvent::AdminAction, None, "src", "one");
    let failed = log.record_with_auth_durable(
        AuditEvent::AdminAction,
        None,
        None,
        "src",
        "two",
        &AuditAuth::default(),
    );
    assert!(failed.is_err(), "the WAL error must reach a durable caller");
    assert_eq!(log.len(), 2, "the entry must stay buffered");
    assert_eq!(*sink.appended.lock().unwrap(), vec![1]);
}

#[test]
fn a_full_buffer_keeps_later_entries_in_the_wal_only() {
    let sink = Arc::new(RecordingSink {
        appended: std::sync::Mutex::new(Vec::new()),
        fail_seq: u64::MAX,
    });
    let mut log = AuditLog::new(1);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    let total = HARD_BOUND_MULTIPLE as u64 + 3;
    for i in 0..total {
        log.record(AuditEvent::AdminAction, None, "src", &format!("entry-{i}"));
    }

    assert_eq!(log.len(), HARD_BOUND_MULTIPLE, "the buffer stays bounded");
    assert!(log.is_full());
    assert_eq!(
        log.last_seq(),
        total,
        "the chain covers the WAL-only entries"
    );
    assert_eq!(
        log.wal_only(),
        Some(WalOnlyRange {
            first_seq: HARD_BOUND_MULTIPLE as u64 + 1,
            through_seq: total,
            position: total * 10,
        })
    );
    assert_eq!(sink.appended.lock().unwrap().len() as u64, total);
}

#[test]
fn a_full_buffer_with_a_refusing_wal_takes_no_seq() {
    let sink = Arc::new(RecordingSink {
        appended: std::sync::Mutex::new(Vec::new()),
        fail_seq: HARD_BOUND_MULTIPLE as u64 + 1,
    });
    let mut log = AuditLog::new(1);
    log.set_wal_sink(Arc::clone(&sink) as Arc<dyn AuditWalSink>);
    for i in 0..HARD_BOUND_MULTIPLE {
        log.record(AuditEvent::AdminAction, None, "src", &format!("entry-{i}"));
    }
    let (seq, hash) = (log.last_seq(), log.last_hash().to_string());

    let lost = log.record_with_auth_durable(
        AuditEvent::AdminAction,
        None,
        None,
        "src",
        "lost",
        &AuditAuth::default(),
    );

    assert!(lost.is_err(), "the caller must see the error");
    assert_eq!(log.last_seq(), seq, "a lost entry takes no seq");
    assert_eq!(log.last_hash(), hash, "the chain stays whole");
    assert_eq!(log.len(), HARD_BOUND_MULTIPLE);
}

#[test]
fn a_committed_range_ends_only_when_nothing_followed_it() {
    let mut log = AuditLog::new(1);
    let committed = WalOnlyRange {
        first_seq: 5,
        through_seq: 7,
        position: 70,
    };
    log.wal_only = Some(WalOnlyRange {
        through_seq: 9,
        position: 90,
        ..committed
    });
    assert!(!log.is_persisted(6));

    log.note_wal_only_committed(committed);
    assert_eq!(
        log.wal_only(),
        Some(WalOnlyRange {
            first_seq: 8,
            through_seq: 9,
            position: 90,
        })
    );
    assert!(log.is_persisted(6));
    assert!(!log.is_persisted(8));

    log.note_wal_only_committed(WalOnlyRange {
        first_seq: 8,
        through_seq: 9,
        position: 90,
    });
    assert_eq!(log.wal_only(), None);
    assert!(log.is_persisted(9));
}

#[test]
fn snapshot_keeps_entries_until_evicted() {
    let mut log = AuditLog::new(100);
    log.record(
        AuditEvent::SnapshotBegin,
        None,
        "node-1",
        "snapshot started",
    );
    log.record(AuditEvent::SnapshotEnd, None, "node-1", "snapshot done");

    let snapshot = log.snapshot_for_persistence();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(log.len(), 2, "a snapshot must not remove buffered entries");

    // An entry recorded after the snapshot must survive eviction of the snapshot.
    log.record(AuditEvent::AdminAction, None, "node-1", "late entry");
    let through_seq = snapshot.last().map(|e| e.seq).expect("non-empty snapshot");
    log.evict_persisted(through_seq);

    assert_eq!(log.len(), 1);
    assert_eq!(log.all()[0].detail, "late entry");
}

#[test]
fn evict_persisted_on_empty_log_is_noop() {
    let mut log = AuditLog::new(100);
    log.evict_persisted(u64::MAX);
    assert!(log.is_empty());
}

#[test]
fn all_event_types_representable() {
    let events = [
        AuditEvent::AuthSuccess,
        AuditEvent::AuthFailure,
        AuditEvent::AuthzDenied,
        AuditEvent::PrivilegeChange,
        AuditEvent::TenantCreated,
        AuditEvent::TenantDeleted,
        AuditEvent::SnapshotBegin,
        AuditEvent::SnapshotEnd,
        AuditEvent::RestoreBegin,
        AuditEvent::RestoreEnd,
        AuditEvent::CertRotation,
        AuditEvent::CertRotationFailed,
        AuditEvent::KeyRotation,
        AuditEvent::ConfigChange,
        AuditEvent::NodeJoined,
        AuditEvent::NodeLeft,
        AuditEvent::AdminAction,
        // New variants (13 additions):
        AuditEvent::DatabaseCreated,
        AuditEvent::DatabaseDropped,
        AuditEvent::DatabaseRenamed,
        AuditEvent::DatabaseQuotaChanged,
        AuditEvent::DatabaseCloned,
        AuditEvent::DatabaseMirrored,
        AuditEvent::DatabasePromoted,
        AuditEvent::DatabaseMaterialized,
        AuditEvent::TenantMoved,
        AuditEvent::DatabaseBackedUp,
        AuditEvent::DatabaseRestored,
        AuditEvent::DmlAudit,
        AuditEvent::DatabaseAuditDmlChanged,
    ];

    let mut log = AuditLog::new(100);
    for event in events {
        log.record(event, None, "test", "");
    }
    assert_eq!(log.len(), 30);
}

#[test]
fn record_with_database_id_propagates() {
    use nodedb_types::DatabaseId;
    let mut log = AuditLog::new(100);
    let db_id = DatabaseId::new(42);
    log.record_with_database(
        AuditEvent::DatabaseCreated,
        None,
        Some(db_id),
        "admin",
        "CREATE DATABASE mydb",
    );
    let entries = log.query_by_database(db_id);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].database_id, Some(db_id));
    assert_eq!(entries[0].event, AuditEvent::DatabaseCreated);
}

#[test]
fn appends_link_each_entry_to_its_predecessor() {
    let mut log = AuditLog::new(100);
    log.record(AuditEvent::AuthSuccess, None, "src", "login");
    log.record(AuditEvent::DdlChange, None, "src", "alter");
    log.record(AuditEvent::AdminAction, None, "src", "op");
    let entries = log.all();
    assert!(entries[0].prev_hash.is_empty());
    assert_eq!(entries[1].prev_hash, hash_entry(&entries[0]));
    assert_eq!(entries[2].prev_hash, hash_entry(&entries[1]));
    assert_eq!(log.last_hash(), hash_entry(&entries[2]));
    assert_eq!(log.last_seq(), 3);
}
