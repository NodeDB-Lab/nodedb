use nodedb_crdt::{
    CompensationHint, Constraint, ConstraintKind, DeadLetterQueue, EnqueueDeadLetterArgs,
};

use super::*;

fn entry(collection: &str, source_lsn: u64) -> DeadLetter {
    let mut dlq = DeadLetterQueue::new(4);
    let id = dlq
        .enqueue(EnqueueDeadLetterArgs {
            peer_id: 1,
            user_id: 0,
            tenant_id: 3,
            delta: b"delta".to_vec(),
            constraint: &Constraint {
                name: "email_unique".into(),
                collection: collection.into(),
                field: "email".into(),
                kind: ConstraintKind::Unique,
            },
            reason: "duplicate".into(),
            hint: CompensationHint::ManualIntervention {
                reason: "duplicate".into(),
            },
        })
        .expect("enqueue");
    dlq.bind_source(id, source_lsn).cloned().expect("bound")
}

fn open() -> (tempfile::TempDir, SparseEngine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open");
    (dir, engine)
}

#[test]
fn stored_entries_survive_a_reopen_once_per_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sparse.redb");
    let first = entry("users", 5);
    {
        let engine = SparseEngine::open(&path).expect("open");
        engine.put_crdt_dead_letter(1, 3, 5, &first).expect("put");
        engine
            .put_crdt_dead_letter(1, 3, 5, &first)
            .expect("put again");
        engine
            .put_crdt_dead_letter(1, 4, 6, &entry("users", 6))
            .expect("put other tenant");
    }
    let engine = SparseEngine::open(&path).expect("reopen");
    assert_eq!(
        engine.load_crdt_dead_letters(1, 3).expect("load"),
        vec![first]
    );
}

#[test]
fn a_broken_table_fails_the_store_and_the_load() {
    let (_dir, engine) = open();
    engine.break_crdt_dead_letter_table_for_test();
    assert!(
        engine
            .put_crdt_dead_letter(1, 3, 5, &entry("users", 5))
            .is_err()
    );
    assert!(engine.load_crdt_dead_letters(1, 3).is_err());
}

#[test]
fn an_undecodable_entry_fails_the_load() {
    let (_dir, engine) = open();
    engine.put_raw_crdt_dead_letter_for_test(1, 3, 5, b"\xc1");
    assert!(engine.load_crdt_dead_letters(1, 3).is_err());
}

#[test]
fn a_purged_collection_or_tenant_leaves_no_entry() {
    let (_dir, engine) = open();
    engine
        .put_crdt_dead_letter(1, 3, 5, &entry("users", 5))
        .expect("put");
    engine
        .put_crdt_dead_letter(1, 3, 6, &entry("orders", 6))
        .expect("put");
    engine
        .put_crdt_dead_letter(2, 3, 7, &entry("users", 7))
        .expect("put");

    assert_eq!(
        engine
            .delete_crdt_dead_letters_for_collection(1, 3, "users")
            .expect("purge collection"),
        1
    );
    assert_eq!(engine.load_crdt_dead_letters(1, 3).expect("load").len(), 1);
    assert_eq!(
        engine
            .delete_crdt_dead_letters_for_tenant(3)
            .expect("purge tenant"),
        2
    );
    assert!(
        engine
            .load_crdt_dead_letters(1, 3)
            .expect("load")
            .is_empty()
    );
    assert!(
        engine
            .load_crdt_dead_letters(2, 3)
            .expect("load")
            .is_empty()
    );
}
