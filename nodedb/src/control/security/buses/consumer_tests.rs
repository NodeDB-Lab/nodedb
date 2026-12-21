use super::*;
use crate::control::security::buses::session_invalidation::{
    SessionInvalidationBus, SessionInvalidationReason,
};
use crate::control::security::buses::user_change::UserChangeBus;

fn make_audit() -> Arc<Mutex<AuditLog>> {
    Arc::new(Mutex::new(AuditLog::new(1_000)))
}

fn invalidated(user_id: u64) -> SessionInvalidated {
    SessionInvalidated {
        user_id,
        reason: SessionInvalidationReason::UserDropped,
    }
}

#[tokio::test]
async fn session_invalidated_produces_audit_row() {
    let audit = make_audit();
    let (si_bus, si_rx) = SessionInvalidationBus::new();
    let (uc_bus, uc_rx) = UserChangeBus::new();

    let handle = spawn_bus_consumer(si_rx, uc_rx, Arc::clone(&audit));

    si_bus.publish(invalidated(99));

    drop(si_bus);
    drop(uc_bus);
    handle
        .expect("bus consumer spawns under #[tokio::test]")
        .await
        .expect("consumer task panicked");

    let log = audit.lock().unwrap();
    let rows = log.query_by_event(&AuditEvent::SessionRevoked);
    assert_eq!(rows.len(), 1, "expected exactly one SessionRevoked row");
    assert!(rows[0].detail.contains("user_id=99"));
    assert!(rows[0].detail.contains("UserDropped"));
}

#[tokio::test]
async fn user_changed_produces_audit_row() {
    let audit = make_audit();
    let (si_bus, si_rx) = SessionInvalidationBus::new();
    let (uc_bus, uc_rx) = UserChangeBus::new();

    let handle = spawn_bus_consumer(si_rx, uc_rx, Arc::clone(&audit));

    uc_bus.publish(UserChanged { user_id: 55 });

    drop(si_bus);
    drop(uc_bus);
    handle
        .expect("bus consumer spawns under #[tokio::test]")
        .await
        .expect("consumer task panicked");

    let log = audit.lock().unwrap();
    let rows = log.query_by_event(&AuditEvent::PrivilegeChange);
    assert_eq!(rows.len(), 1);
    assert!(rows[0].detail.contains("user_id=55"));
}

#[tokio::test]
async fn both_buses_produce_rows() {
    let audit = make_audit();
    let (si_bus, si_rx) = SessionInvalidationBus::new();
    let (uc_bus, uc_rx) = UserChangeBus::new();

    let handle = spawn_bus_consumer(si_rx, uc_rx, Arc::clone(&audit));

    si_bus.publish(SessionInvalidated {
        user_id: 1,
        reason: SessionInvalidationReason::UserDeactivated,
    });
    uc_bus.publish(UserChanged { user_id: 2 });

    drop(si_bus);
    drop(uc_bus);
    handle
        .expect("bus consumer spawns under #[tokio::test]")
        .await
        .expect("consumer task panicked");

    let log = audit.lock().unwrap();
    assert_eq!(log.query_by_event(&AuditEvent::SessionRevoked).len(), 1);
    assert_eq!(log.query_by_event(&AuditEvent::PrivilegeChange).len(), 1);
}

/// A publisher that overruns the consumer costs audit rows only. The lost
/// count reaches the audit log, and the events still held are recorded.
#[tokio::test]
async fn a_lag_records_how_many_rows_it_lost() {
    let audit = make_audit();
    let (si_bus, si_rx) = SessionInvalidationBus::new();
    let (uc_bus, uc_rx) = UserChangeBus::new();

    // The consumer starts after the overrun, so the lag is certain.
    let overrun = 3;
    for user_id in 0..(SESSION_INVALIDATION_CHANNEL_CAPACITY as u64 + overrun) {
        si_bus.publish(invalidated(user_id));
    }
    let handle = spawn_bus_consumer(si_rx, uc_rx, Arc::clone(&audit));

    drop(si_bus);
    drop(uc_bus);
    handle
        .expect("bus consumer spawns under #[tokio::test]")
        .await
        .expect("consumer task panicked");

    let log = audit.lock().unwrap();
    let lagged = log.query_by_event(&AuditEvent::AuditBusLagged);
    assert_eq!(lagged.len(), 1);
    assert!(lagged[0].detail.contains(SESSION_INVALIDATION_BUS));
    assert!(lagged[0].detail.contains(&format!("dropped={overrun}")));
    assert_eq!(
        log.query_by_event(&AuditEvent::SessionRevoked).len(),
        SESSION_INVALIDATION_CHANNEL_CAPACITY
    );
}

/// A lag on the user-change bus costs its audit rows and nothing else.
#[tokio::test]
async fn a_user_change_lag_records_how_many_rows_it_lost() {
    let audit = make_audit();
    let (si_bus, si_rx) = SessionInvalidationBus::new();
    let (uc_bus, uc_rx) = UserChangeBus::new();

    for user_id in 0..(USER_CHANGE_CHANNEL_CAPACITY as u64 + 1) {
        uc_bus.publish(UserChanged { user_id });
    }
    let handle = spawn_bus_consumer(si_rx, uc_rx, Arc::clone(&audit));

    drop(si_bus);
    drop(uc_bus);
    handle
        .expect("bus consumer spawns under #[tokio::test]")
        .await
        .expect("consumer task panicked");

    let log = audit.lock().unwrap();
    let lagged = log.query_by_event(&AuditEvent::AuditBusLagged);
    assert_eq!(lagged.len(), 1);
    assert!(lagged[0].detail.contains(USER_CHANGE_BUS));
}

#[test]
fn bus_consumer_entries_survive_a_crash() {
    use crate::control::security::audit::restore::{audit_with_test_wal, replay_after_crash};

    let dir = tempfile::tempdir().expect("tempdir");
    let (audit, wal) = audit_with_test_wal(dir.path());
    record_rows(
        &audit,
        &[
            BusRow::from(&invalidated(41)),
            BusRow::from(&UserChanged { user_id: 42 }),
            lag_row(USER_CHANGE_BUS, 3),
        ],
    );
    drop(audit);

    let sources: Vec<String> = replay_after_crash(&wal)
        .into_iter()
        .map(|e| e.source)
        .collect();
    for source in [
        "session_invalidation_bus",
        "user_change_bus",
        "bus_consumer",
    ] {
        assert!(
            sources.iter().any(|s| s == source),
            "the {source} entry must replay after a crash: {sources:?}"
        );
    }
}
