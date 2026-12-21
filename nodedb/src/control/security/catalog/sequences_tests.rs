use super::*;
use crate::control::security::catalog::types::SystemCatalog;

fn make_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, catalog)
}

fn seq(database_id: u64, tenant_id: u64, name: &str) -> StoredSequence {
    StoredSequence::new(database_id, tenant_id, name.into(), "admin".into())
}

#[test]
fn put_get_sequence() {
    let (_dir, cat) = make_catalog();
    cat.put_sequence(&seq(2, 1, "order_seq")).unwrap();

    let loaded = cat.get_sequence(2, 1, "order_seq").unwrap().unwrap();
    assert_eq!(loaded.name, "order_seq");
    assert_eq!(loaded.increment, 1);
    assert_eq!(loaded.start_value, 1);
}

#[test]
fn delete_sequence() {
    let (_dir, cat) = make_catalog();
    cat.put_sequence(&seq(2, 1, "s1")).unwrap();
    assert!(cat.delete_sequence(2, 1, "s1").unwrap());
    assert!(!cat.delete_sequence(2, 1, "s1").unwrap());
    assert!(cat.get_sequence(2, 1, "s1").unwrap().is_none());
}

#[test]
fn delete_sequence_removes_the_counter_too() {
    let (_dir, cat) = make_catalog();
    cat.put_sequence(&seq(2, 1, "s1")).unwrap();
    cat.put_sequence_state(&SequenceState::new(2, 1, "s1".into(), 90, 1))
        .unwrap();

    cat.delete_sequence(2, 1, "s1").unwrap();
    assert!(
        cat.get_sequence_state(2, 1, "s1").unwrap().is_none(),
        "a counter outliving its definition rewinds a recreated sequence"
    );
}

#[test]
fn load_for_tenant() {
    let (_dir, cat) = make_catalog();
    for i in 0..3 {
        cat.put_sequence(&seq(2, 1, &format!("s{i}"))).unwrap();
    }
    cat.put_sequence(&seq(2, 2, "other")).unwrap();

    assert_eq!(cat.load_sequences_for_tenant(2, 1).unwrap().len(), 3);
    assert_eq!(cat.load_all_sequences().unwrap().len(), 4);
}

#[test]
fn load_in_database_excludes_another_database() {
    let (_dir, cat) = make_catalog();
    cat.put_sequence(&seq(2, 1, "order_seq")).unwrap();
    cat.put_sequence(&seq(2, 5, "order_seq")).unwrap();
    cat.put_sequence(&seq(3, 1, "order_seq")).unwrap();

    assert_eq!(cat.load_sequences_in_database(2).unwrap().len(), 2);
    assert_eq!(cat.load_sequences_in_database(3).unwrap().len(), 1);
}

#[test]
fn sequence_state_roundtrip() {
    let (_dir, cat) = make_catalog();
    let state = SequenceState::new(2, 1, "s1".into(), 1, 1);
    cat.put_sequence_state(&state).unwrap();

    let loaded = cat.get_sequence_state(2, 1, "s1").unwrap().unwrap();
    assert_eq!(loaded.current_value, 1);
    assert!(!loaded.is_called);
}

/// One name, two databases, one tenant: each database keeps its own
/// definition and its own counter, and a delete in one leaves the other
/// whole. Drop the `database_id` segment from the key and this fails.
#[test]
fn sequences_of_one_database_survive_a_delete_in_another() {
    let (_dir, cat) = make_catalog();

    let mut first = seq(1, 7, "order_id");
    first.start_value = 100;
    let mut second = seq(2, 7, "order_id");
    second.start_value = 500;
    cat.put_sequence(&first).unwrap();
    cat.put_sequence(&second).unwrap();
    cat.put_sequence_state(&SequenceState::new(1, 7, "order_id".into(), 140, 1))
        .unwrap();
    cat.put_sequence_state(&SequenceState::new(2, 7, "order_id".into(), 560, 1))
        .unwrap();

    assert_eq!(
        cat.get_sequence(1, 7, "order_id")
            .unwrap()
            .unwrap()
            .start_value,
        100
    );
    assert_eq!(
        cat.get_sequence(2, 7, "order_id")
            .unwrap()
            .unwrap()
            .start_value,
        500
    );
    assert_eq!(
        cat.get_sequence_state(1, 7, "order_id")
            .unwrap()
            .unwrap()
            .current_value,
        140
    );
    assert_eq!(
        cat.get_sequence_state(2, 7, "order_id")
            .unwrap()
            .unwrap()
            .current_value,
        560
    );

    assert!(cat.delete_sequence(1, 7, "order_id").unwrap());

    assert!(cat.get_sequence(1, 7, "order_id").unwrap().is_none());
    assert!(cat.get_sequence_state(1, 7, "order_id").unwrap().is_none());
    assert_eq!(
        cat.get_sequence(2, 7, "order_id")
            .unwrap()
            .unwrap()
            .start_value,
        500,
        "the other database keeps its definition"
    );
    assert_eq!(
        cat.get_sequence_state(2, 7, "order_id")
            .unwrap()
            .unwrap()
            .current_value,
        560,
        "the other database keeps its counter"
    );
}
