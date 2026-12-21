use super::super::key::{SortColumn, SortDirection};
use super::*;

fn make_def(name: &str, collection: &str) -> SortedIndexDef {
    SortedIndexDef {
        name: name.into(),
        collection: collection.into(),
        key_column: "player_id".into(),
        encoder: SortKeyEncoder::new(vec![SortColumn {
            name: "score".into(),
            direction: SortDirection::Desc,
        }]),
        window: WindowConfig::none(),
    }
}

fn make_entry(player_id: &str, score: i64) -> (Vec<u8>, Vec<u8>) {
    let pk = player_id.as_bytes().to_vec();
    let value = nodedb_types::json_to_msgpack(&serde_json::json!({
        "player_id": player_id,
        "score": score,
    }))
    .unwrap();
    (pk, value)
}

fn scored(score: i64) -> serde_json::Value {
    serde_json::json!({ "score": score })
}

#[test]
fn register_and_backfill() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    let entries = vec![
        make_entry("alice", 100),
        make_entry("bob", 200),
        make_entry("charlie", 150),
    ];
    let count = mgr.register(0, 1, def, entries.into_iter());
    assert_eq!(count, 3);
    assert_eq!(mgr.count(0, 1, "lb", 0), Some(3));
}

#[test]
fn rank_with_desc_score() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    let entries = vec![
        make_entry("alice", 100),
        make_entry("bob", 300),
        make_entry("charlie", 200),
    ];
    mgr.register(0, 1, def, entries.into_iter());

    // DESC: bob(300) = rank 1, charlie(200) = rank 2, alice(100) = rank 3
    assert_eq!(mgr.rank(0, 1, "lb", b"bob", 0), Some(1));
    assert_eq!(mgr.rank(0, 1, "lb", b"charlie", 0), Some(2));
    assert_eq!(mgr.rank(0, 1, "lb", b"alice", 0), Some(3));
}

#[test]
fn top_k() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    let entries = vec![
        make_entry("alice", 100),
        make_entry("bob", 300),
        make_entry("charlie", 200),
    ];
    mgr.register(0, 1, def, entries.into_iter());

    let top2 = mgr.top_k(0, 1, "lb", 2, 0).unwrap();
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0], (1, b"bob".to_vec()));
    assert_eq!(top2[1], (2, b"charlie".to_vec()));
}

#[test]
fn on_put_updates_index() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    mgr.register(0, 1, def, std::iter::empty());

    let tbl_key = super::super::super::engine_helpers::table_key(0, 1, "scores");

    // Simulate PUTs.
    mgr.on_put(tbl_key, b"alice", Some(&scored(100)));
    mgr.on_put(tbl_key, b"bob", Some(&scored(200)));

    assert_eq!(mgr.count(0, 1, "lb", 0), Some(2));
    // DESC: bob(200) = rank 1, alice(100) = rank 2
    assert_eq!(mgr.rank(0, 1, "lb", b"bob", 0), Some(1));
    assert_eq!(mgr.rank(0, 1, "lb", b"alice", 0), Some(2));
}

#[test]
fn on_delete_removes_from_index() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    let entries = vec![make_entry("alice", 100), make_entry("bob", 200)];
    mgr.register(0, 1, def, entries.into_iter());

    let tbl_key = super::super::super::engine_helpers::table_key(0, 1, "scores");
    mgr.on_delete(tbl_key, b"bob");

    assert_eq!(mgr.count(0, 1, "lb", 0), Some(1));
    assert_eq!(mgr.rank(0, 1, "lb", b"alice", 0), Some(1));
    assert!(mgr.rank(0, 1, "lb", b"bob", 0).is_none());
}

#[test]
fn drop_index() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    mgr.register(0, 1, def, std::iter::empty());

    assert!(mgr.drop(0, 1, "lb"));
    assert!(!mgr.drop(0, 1, "lb")); // Already dropped.
    assert!(mgr.count(0, 1, "lb", 0).is_none());
}

#[test]
fn score_lookup() {
    let mut mgr = SortedIndexManager::new();
    let def = make_def("lb", "scores");
    let entries = vec![make_entry("alice", 100)];
    mgr.register(0, 1, def, entries.into_iter());

    let sort_key = mgr.score(0, 1, "lb", b"alice");
    assert!(sort_key.is_some());
    assert!(mgr.score(0, 1, "lb", b"nonexistent").is_none());
}

/// Registering a name that already exists must leave the collection bound
/// to it EXACTLY once.
///
/// A binding list that could hold the same index twice makes every later
/// PUT do its work twice and exports the index twice into a checkpoint —
/// and nothing downstream can tell the duplicate from two real indexes.
#[test]
fn re_registering_leaves_one_binding_and_a_working_index() {
    let mut mgr = SortedIndexManager::new();
    let tbl_key = super::super::super::engine_helpers::table_key(0, 1, "scores");

    mgr.register(
        0,
        1,
        make_def("lb", "scores"),
        vec![make_entry("alice", 100), make_entry("bob", 200)].into_iter(),
    );
    let rebuilt = mgr.register(
        0,
        1,
        make_def("lb", "scores"),
        vec![
            make_entry("alice", 100),
            make_entry("bob", 200),
            make_entry("carol", 300),
        ]
        .into_iter(),
    );

    assert_eq!(rebuilt, 3, "re-registration rebuilds from the rows given");
    assert_eq!(
        mgr.collection_indexes
            .get(&tbl_key)
            .map(|bound| bound.len()),
        Some(1),
        "the collection must be bound to the index exactly once"
    );
    assert_eq!(
        mgr.export_for_table(tbl_key).len(),
        1,
        "a checkpoint must export the index once, not twice"
    );

    // The rebuilt index still answers, from the rows it was rebuilt with.
    assert_eq!(mgr.count(0, 1, "lb", 0), Some(3));
    assert_eq!(mgr.rank(0, 1, "lb", b"carol", 0), Some(1));
    assert_eq!(mgr.rank(0, 1, "lb", b"alice", 0), Some(3));

    // And it is still maintained on write — one insert, not two trees.
    mgr.on_put(tbl_key, b"dave", Some(&scored(400)));
    assert_eq!(mgr.rank(0, 1, "lb", b"dave", 0), Some(1));
    assert_eq!(mgr.count(0, 1, "lb", 0), Some(4));
}

/// A single `drop` must fully unregister, with no second binding hiding
/// behind it — which is what a duplicated entry would leave.
#[test]
fn dropping_a_re_registered_index_leaves_nothing_behind() {
    let mut mgr = SortedIndexManager::new();
    let tbl_key = super::super::super::engine_helpers::table_key(0, 1, "scores");

    mgr.register(0, 1, make_def("lb", "scores"), std::iter::empty());
    mgr.register(0, 1, make_def("lb", "scores"), std::iter::empty());

    assert!(mgr.drop(0, 1, "lb"));
    assert!(!mgr.drop(0, 1, "lb"), "one drop must remove one index");
    assert!(
        !mgr.has_indexes(tbl_key),
        "the collection must be left with no sorted index bound to it"
    );
    assert!(mgr.export_for_table(tbl_key).is_empty());
}

/// Re-registering the same name over a DIFFERENT collection must move the
/// binding, not add one. Left behind, the old collection's next PUT would
/// splice its own rows into an index that no longer covers it.
#[test]
fn re_registering_onto_another_collection_moves_the_binding() {
    let mut mgr = SortedIndexManager::new();
    let old_key = super::super::super::engine_helpers::table_key(0, 1, "scores");
    let new_key = super::super::super::engine_helpers::table_key(0, 1, "ladder");

    mgr.register(
        0,
        1,
        make_def("lb", "scores"),
        vec![make_entry("alice", 100)].into_iter(),
    );
    mgr.register(
        0,
        1,
        make_def("lb", "ladder"),
        vec![make_entry("bob", 200)].into_iter(),
    );

    assert!(
        !mgr.has_indexes(old_key),
        "the old collection must no longer maintain this index"
    );
    assert!(mgr.has_indexes(new_key));
    assert_eq!(mgr.count(0, 1, "lb", 0), Some(1));

    // A write to the collection the index no longer covers must not reach it.
    mgr.on_put(old_key, b"ghost", Some(&scored(999)));
    assert_eq!(
        mgr.rank(0, 1, "lb", b"ghost", 0),
        None,
        "a row from the abandoned collection must not enter the index"
    );
    assert_eq!(mgr.count(0, 1, "lb", 0), Some(1));
}
