use super::*;
use crate::control::security::audit::AuditEvent;

/// Records each export and whether the audit lock was free at that moment.
struct ProbeSink {
    audit: Arc<Mutex<AuditLog>>,
    seen: Mutex<Vec<(u64, bool)>>,
    active: bool,
}

impl AuditExportSink for ProbeSink {
    fn is_active(&self) -> bool {
        self.active
    }

    fn export(&self, entry: AuditEntry) {
        let unlocked = self.audit.try_lock().is_ok();
        self.seen
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((entry.seq, unlocked));
    }
}

fn probe(active: bool) -> (Arc<Mutex<AuditLog>>, Arc<ProbeSink>) {
    let audit = Arc::new(Mutex::new(AuditLog::new(100)));
    let sink = Arc::new(ProbeSink {
        audit: Arc::clone(&audit),
        seen: Mutex::new(Vec::new()),
        active,
    });
    lock_audit_log(&audit).set_export_sink(Arc::clone(&sink) as Arc<dyn AuditExportSink>);
    (audit, sink)
}

#[test]
fn export_runs_after_the_lock_releases() {
    let (audit, sink) = probe(true);
    {
        let mut log = lock_audit_log(&audit);
        log.record(AuditEvent::AdminAction, None, "src", "a");
        log.record(AuditEvent::AuthSuccess, None, "src", "b");
        assert!(
            sink.seen.lock().unwrap().is_empty(),
            "no export under the lock"
        );
    }
    assert_eq!(*sink.seen.lock().unwrap(), vec![(1, true), (2, true)]);
}

#[test]
fn plain_lock_entries_export_on_the_next_guard_drop() {
    let (audit, sink) = probe(true);
    audit
        .lock()
        .unwrap()
        .record(AuditEvent::AdminAction, None, "src", "plain");
    drop(lock_audit_log(&audit));
    assert_eq!(*sink.seen.lock().unwrap(), vec![(1, true)]);
}

#[test]
fn inactive_sink_gets_nothing() {
    let (audit, sink) = probe(false);
    lock_audit_log(&audit).record(AuditEvent::AdminAction, None, "src", "off");
    assert!(sink.seen.lock().unwrap().is_empty());
    assert!(audit.lock().unwrap().take_export_pending().0.is_empty());
}
