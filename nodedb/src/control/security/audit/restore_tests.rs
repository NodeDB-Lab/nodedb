use std::sync::Mutex;

use super::*;
use crate::control::security::audit::emitter::{ArcAuditEmitter, AuditEmitContext, AuditEmitter};
use crate::control::security::audit::{AuditEvent, verify_chain};

#[test]
fn unflushed_entries_survive_a_crash_and_the_chain_continues() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal_path = dir.path().join("restore.wal");
    let catalog_path = dir.path().join("system.redb");

    let first_life_seqs: Vec<u64> = {
        let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("open WAL"));
        let catalog = SystemCatalog::open(&catalog_path).expect("open catalog");
        let audit = Arc::new(Mutex::new(
            restore_audit_log(&catalog, &wal).expect("first boot"),
        ));
        ArcAuditEmitter(Arc::clone(&audit)).emit(
            AuditEvent::AuthzDenied,
            "emitter",
            "denied",
            AuditEmitContext::new(None, "u1", "alice"),
        );
        let mut log = audit.lock().expect("audit lock");
        log.record(AuditEvent::AdminAction, None, "direct", "record");
        let seqs = log.all().iter().map(|e| e.seq).collect();
        // No flush runs: dropping everything here is the crash.
        drop(log);
        seqs
    };

    let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("reopen WAL"));
    let catalog = SystemCatalog::open(&catalog_path).expect("reopen catalog");
    let mut log = restore_audit_log(&catalog, &wal).expect("second boot");
    let persisted: Vec<u64> = catalog
        .load_recent_audit_entries(usize::MAX, |_| true)
        .expect("read catalog")
        .iter()
        .map(|e| e.seq)
        .collect();
    assert_eq!(
        persisted, first_life_seqs,
        "every entry must survive the crash"
    );

    log.record(AuditEvent::AdminAction, None, "direct", "after restart");
    let mut entries = catalog
        .load_recent_audit_entries(usize::MAX, |_| true)
        .expect("read catalog");
    entries.extend(log.all().iter().cloned());
    let report = verify_chain(&entries, 1, u64::MAX, log.last_hash());
    assert_eq!(
        report.broken_at, None,
        "the chain must continue across the restart"
    );
}

#[test]
fn emitter_entry_survives_a_crash() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (audit, wal) = audit_with_test_wal(dir.path());
    ArcAuditEmitter(Arc::clone(&audit)).emit(
        AuditEvent::PermissionDenied,
        "emitter_site",
        "denied",
        AuditEmitContext::new(None, "u7", "bob"),
    );
    drop(audit);
    let replayed = replay_after_crash(&wal);
    assert!(
        replayed
            .iter()
            .any(|e| e.source == "emitter_site" && e.auth_user_id == "u7"),
        "the emitter entry must replay with its auth fields: {replayed:?}"
    );
}
