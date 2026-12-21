use super::*;

#[test]
fn an_owner_resumes_past_what_it_fired_under_its_own_lease_only() {
    let cursor = CdcOffset::data_event(0, 5, 1);
    let fired = CdcOffset::data_event(0, 9, 2);
    let mut firing = FiringState::default();
    assert_eq!(firing.resume(3, (1, 4), cursor), cursor);

    firing.record(3, (1, 4), fired, false);
    assert_eq!(firing.resume(3, (1, 4), cursor), fired);
    // A later term is a new lease: it starts from the cursor.
    assert_eq!(firing.resume(3, (1, 5), cursor), cursor);
    // Another partition keeps its own progress.
    assert_eq!(firing.resume(4, (1, 4), cursor), cursor);
    // A cursor past the recorded progress wins.
    let later = CdcOffset::data_event(0, 12, 1);
    assert_eq!(firing.resume(3, (1, 4), later), later);
}

#[test]
fn a_partition_never_committed_is_due_an_idle_commit() {
    let mut firing = FiringState::default();
    assert!(firing.idle_commit_due(7));
    firing.committed_at.insert(7, Instant::now());
    assert!(!firing.idle_commit_due(7));
}

/// Events with no action deferred past the cursor do not make the next
/// pass commit at once. An event that ran an action does, until the
/// commit lands.
#[test]
fn only_an_acted_event_owes_an_immediate_commit() {
    let lease = (1, 4);
    let mut firing = FiringState::default();
    firing.record(3, lease, CdcOffset::data_event(0, 5, 1), false);
    firing.record(3, lease, CdcOffset::data_event(0, 6, 1), false);
    assert!(!firing.owes_acted_commit(3, lease));

    firing.record(3, lease, CdcOffset::data_event(0, 7, 1), true);
    firing.record(3, lease, CdcOffset::data_event(0, 8, 1), false);
    assert!(firing.owes_acted_commit(3, lease));
    // Another lease owes nothing for this lease's events.
    assert!(!firing.owes_acted_commit(3, (1, 5)));

    firing.committed(3);
    assert!(!firing.owes_acted_commit(3, lease));
    assert!(!firing.idle_commit_due(3));
}

/// Outside the default database the event names its collection
/// qualified and the trigger is registered under the bare name. The
/// action check finds it. A bare event name there finds nothing.
#[test]
fn a_non_default_database_event_finds_its_trigger() {
    use crate::control::security::catalog::trigger_types::*;

    let dir = tempfile::tempdir().expect("create fire test directory");
    let (_wal, _watermarks, state, _dlq, _cdc) = crate::event::test_utils::event_test_deps(&dir);
    let db = crate::types::DatabaseId::new(7);
    state.trigger_registry.register(StoredTrigger {
        tenant_id: 1,
        database_id: db,
        name: "on_ins".into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: "BEGIN RETURN; END".into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::default(),
        security: TriggerSecurity::default(),
        batch_mode: TriggerBatchMode::default(),
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    });

    let event = crate::event::test_utils::write_event_in(db, "orders");
    assert!(has_actions(&state, &event));

    let mut unqualified = event.clone();
    unqualified.collection = std::sync::Arc::from("orders");
    assert!(!has_actions(&state, &unqualified));
}
