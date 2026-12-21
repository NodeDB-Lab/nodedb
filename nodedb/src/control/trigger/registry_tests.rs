use super::*;
use crate::control::security::catalog::trigger_types::*;
use nodedb_types::DatabaseId;

fn sample(name: &str, coll: &str, timing: TriggerTiming, insert: bool) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 1,
        database_id: nodedb_types::id::DatabaseId::DEFAULT,
        name: name.to_string(),
        collection: coll.to_string(),
        timing,
        events: TriggerEvents {
            on_insert: insert,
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
    }
}

#[test]
fn register_and_match() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t1", "orders", TriggerTiming::After, true));
    let matched = reg.get_matching(DatabaseId::DEFAULT, 1, "orders", DmlEvent::Insert);
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].name, "t1");
}

#[test]
fn no_match_wrong_event() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t1", "orders", TriggerTiming::After, true));
    assert!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "orders", DmlEvent::Delete)
            .is_empty()
    );
}

#[test]
fn no_match_wrong_collection() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t1", "orders", TriggerTiming::After, true));
    assert!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "users", DmlEvent::Insert)
            .is_empty()
    );
}

#[test]
fn disabled_not_matched() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t1", "orders", TriggerTiming::After, true));
    reg.set_enabled(DatabaseId::DEFAULT, 1, "t1", false);
    assert!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "orders", DmlEvent::Insert)
            .is_empty()
    );
}

#[test]
fn sorted_by_priority() {
    let reg = TriggerRegistry::new();
    let mut t2 = sample("b_trigger", "c", TriggerTiming::After, true);
    t2.priority = 10;
    let mut t1 = sample("a_trigger", "c", TriggerTiming::After, true);
    t1.priority = 5;
    reg.register(t2);
    reg.register(t1);
    let matched = reg.get_matching(DatabaseId::DEFAULT, 1, "c", DmlEvent::Insert);
    assert_eq!(matched[0].name, "a_trigger");
    assert_eq!(matched[1].name, "b_trigger");
}

#[test]
fn unregister() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t1", "c", TriggerTiming::After, true));
    reg.unregister(DatabaseId::DEFAULT, 1, "t1");
    assert!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "c", DmlEvent::Insert)
            .is_empty()
    );
}

#[test]
fn replacement_moved_to_another_collection_is_removed_from_the_old_one() {
    let reg = TriggerRegistry::new();
    reg.register(sample("t", "orders", TriggerTiming::After, true));
    reg.register(sample("t", "users", TriggerTiming::After, true));

    assert!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "orders", DmlEvent::Insert)
            .is_empty()
    );
    let moved = reg.get_matching(DatabaseId::DEFAULT, 1, "users", DmlEvent::Insert);
    assert_eq!(moved.len(), 1);
    assert_eq!(moved[0].name, "t");
}

#[test]
fn database_scope_isolates_matching_replacement_and_listing() {
    let reg = TriggerRegistry::new();
    let mut other = sample("t", "orders", TriggerTiming::After, true);
    other.database_id = DatabaseId::new(2);
    reg.register(sample("t", "orders", TriggerTiming::After, true));
    reg.register(other.clone());

    let mut replacement = sample("t", "orders", TriggerTiming::After, false);
    replacement.database_id = DatabaseId::new(2);
    reg.register(replacement);

    assert_eq!(
        reg.get_matching(DatabaseId::DEFAULT, 1, "orders", DmlEvent::Insert)
            .len(),
        1
    );
    assert!(
        reg.get_matching(DatabaseId::new(2), 1, "orders", DmlEvent::Insert)
            .is_empty()
    );
    assert_eq!(reg.list_for_tenant(DatabaseId::DEFAULT, 1).len(), 1);
    assert_eq!(reg.list_for_tenant(DatabaseId::new(2), 1).len(), 1);
}

#[test]
fn only_event_plane_triggers_consume_write_events() {
    let reg = TriggerRegistry::new();
    let interest = reg.interest();
    reg.register(sample("before", "checked", TriggerTiming::Before, true));
    let mut sync = sample("sync", "synced", TriggerTiming::After, true);
    sync.execution_mode = TriggerExecutionMode::Sync;
    reg.register(sync);
    let mut deferred = sample("deferred", "deferred", TriggerTiming::After, true);
    deferred.execution_mode = TriggerExecutionMode::Deferred;
    reg.register(deferred);
    reg.register(sample("after", "metrics", TriggerTiming::After, true));

    assert!(interest.contains(DatabaseId::DEFAULT, "metrics"));
    assert!(interest.contains(DatabaseId::DEFAULT, "deferred"));
    assert!(!interest.contains(DatabaseId::DEFAULT, "checked"));
    assert!(!interest.contains(DatabaseId::DEFAULT, "synced"));
}

#[test]
fn a_disabled_or_dropped_trigger_consumes_nothing() {
    let reg = TriggerRegistry::new();
    let interest = reg.interest();
    reg.register(sample("after", "metrics", TriggerTiming::After, true));
    reg.set_enabled(DatabaseId::DEFAULT, 1, "after", false);
    assert!(!interest.contains(DatabaseId::DEFAULT, "metrics"));
    reg.set_enabled(DatabaseId::DEFAULT, 1, "after", true);
    assert!(interest.contains(DatabaseId::DEFAULT, "metrics"));
    reg.unregister(DatabaseId::DEFAULT, 1, "after");
    assert!(!interest.contains(DatabaseId::DEFAULT, "metrics"));
}
