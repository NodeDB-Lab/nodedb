use super::*;

const DB: DatabaseId = DatabaseId::DEFAULT;

fn def(name: &str) -> EventDefinition {
    EventDefinition {
        name: name.into(),
        collection: "orders".into(),
        when_condition: "INSERT".into(),
        then_action: "SELECT 1".into(),
    }
}

fn row(defs: Vec<EventDefinition>) -> StoredCollection {
    let mut row = StoredCollection::new(7, "orders", "admin");
    row.event_defs = defs;
    row
}

fn names(index: &EventDefsIndex, row: &StoredCollection) -> Vec<String> {
    index
        .get(DB, row.tenant_id, &row.name)
        .map(|defs| defs.iter().map(|d| d.name.clone()).collect())
        .unwrap_or_default()
}

#[test]
fn a_collection_with_definitions_consumes_write_events() {
    let index = EventDefsIndex::new();
    let interest = index.interest();
    index.install(DB, &row(vec![def("a")]));
    assert!(interest.contains(DB, "orders"));
    index.install(DB, &row(Vec::new()));
    assert!(!interest.contains(DB, "orders"));
    index.install(DB, &row(vec![def("a")]));
    index.remove(DB, 7, "orders");
    assert!(!interest.contains(DB, "orders"));
}

#[test]
fn install_records_the_definitions() {
    let index = EventDefsIndex::new();
    let r = row(vec![def("a")]);
    index.install(DB, &r);
    assert_eq!(names(&index, &r), vec!["a".to_string()]);
}

#[test]
fn install_replaces_the_previous_definitions() {
    let index = EventDefsIndex::new();
    index.install(DB, &row(vec![def("a")]));
    let r = row(vec![def("b"), def("c")]);
    index.install(DB, &r);
    assert_eq!(names(&index, &r), vec!["b".to_string(), "c".to_string()]);
}

#[test]
fn a_row_with_no_definitions_removes_the_entry() {
    let index = EventDefsIndex::new();
    index.install(DB, &row(vec![def("a")]));
    let r = row(Vec::new());
    index.install(DB, &r);
    assert!(index.get(DB, r.tenant_id, &r.name).is_none());
}

#[test]
fn a_dropped_collection_fires_no_event() {
    let index = EventDefsIndex::new();
    index.install(DB, &row(vec![def("a")]));
    let mut dropped = row(vec![def("a")]);
    dropped.is_active = false;
    index.install(DB, &dropped);
    assert!(index.get(DB, dropped.tenant_id, &dropped.name).is_none());
}

#[test]
fn remove_forgets_a_purged_collection() {
    let index = EventDefsIndex::new();
    let r = row(vec![def("a")]);
    index.install(DB, &r);
    index.remove(DB, r.tenant_id, &r.name);
    assert!(index.get(DB, r.tenant_id, &r.name).is_none());
}

#[test]
fn load_all_skips_inactive_rows() {
    let index = EventDefsIndex::new();
    let live = row(vec![def("a")]);
    let mut gone = StoredCollection::new(7, "gone", "admin");
    gone.event_defs = vec![def("x")];
    gone.is_active = false;
    index.load_all(&[(DB, live.clone()), (DB, gone.clone())]);
    assert_eq!(names(&index, &live), vec!["a".to_string()]);
    assert!(index.get(DB, gone.tenant_id, &gone.name).is_none());
}
