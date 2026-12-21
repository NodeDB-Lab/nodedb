use super::super::key::{SortColumn, SortDirection, SortKeyEncoder};
use super::super::window::WindowConfig;
use super::*;

fn scores_table_key() -> u64 {
    table_key(0, 1, "scores")
}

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

/// Export → restore must reproduce an index that answers the same rank /
/// top-k queries, since those — not the struct's shape — are what a restored
/// collection has to serve.
#[test]
fn export_restore_reproduces_ranking() {
    let mut mgr = SortedIndexManager::new();
    mgr.register(0, 1, make_def("lb", "scores"), std::iter::empty());
    let tbl_key = scores_table_key();
    for (pk, score) in [(&b"alice"[..], 100i64), (b"bob", 300), (b"carol", 200)] {
        mgr.on_put(tbl_key, pk, Some(&serde_json::json!({ "score": score })));
    }

    let exported = mgr.export_for_table(tbl_key);
    assert_eq!(exported.len(), 1, "the registration must export");
    assert_eq!(exported[0].entries.len(), 3, "content must export");
    let def = make_def("lb", "scores");
    let entries = exported[0].entries.clone();

    let mut restored = SortedIndexManager::new();
    restored.restore(0, 1, def, &entries);

    // DESC: bob(300) rank 1, carol(200) rank 2, alice(100) rank 3.
    assert_eq!(restored.rank(0, 1, "lb", b"bob", 0), Some(1));
    assert_eq!(restored.rank(0, 1, "lb", b"carol", 0), Some(2));
    assert_eq!(restored.rank(0, 1, "lb", b"alice", 0), Some(3));
    assert_eq!(restored.count(0, 1, "lb", 0), Some(3));
    assert!(
        restored.has_indexes(tbl_key),
        "the restored index must be wired to its collection, or later PUTs \
         would silently stop maintaining it"
    );
}

/// A restored index must keep tracking writes: the reverse map that routes
/// `on_put` to it is part of the registration, not of the content.
#[test]
fn restored_index_still_maintained_on_put() {
    let mut mgr = SortedIndexManager::new();
    mgr.restore(0, 1, make_def("lb", "scores"), &[]);

    mgr.on_put(
        scores_table_key(),
        b"dave",
        Some(&serde_json::json!({ "score": 50 })),
    );
    assert_eq!(
        mgr.rank(0, 1, "lb", b"dave", 0),
        Some(1),
        "a restored registration must keep tracking later writes"
    );
}

/// A restored windowed index decodes timestamps from the exported keys.
#[test]
fn restored_windowed_index_ranks_inside_the_window() {
    let def = || {
        let mut def = make_def("lb", "scores");
        def.encoder = SortKeyEncoder::new(vec![
            SortColumn {
                name: "score".into(),
                direction: SortDirection::Desc,
            },
            SortColumn {
                name: "ts".into(),
                direction: SortDirection::Desc,
            },
        ]);
        def.window = WindowConfig::custom("ts", 1_000, 2_000);
        def
    };
    let mut mgr = SortedIndexManager::new();
    mgr.register(0, 1, def(), std::iter::empty());
    let rows = [
        (
            &b"before"[..],
            serde_json::json!({ "score": 99, "ts": 999 }),
        ),
        (b"int", serde_json::json!({ "score": 11, "ts": 1_000 })),
        (
            b"float",
            serde_json::json!({ "score": 10.5, "ts": 1_500.5 }),
        ),
        (
            b"iso",
            serde_json::json!({ "score": 5, "ts": "1970-01-01T00:00:01Z" }),
        ),
        (b"after", serde_json::json!({ "score": 50, "ts": 2_000 })),
    ];
    for (pk, doc) in &rows {
        mgr.on_put(scores_table_key(), pk, Some(doc));
    }
    let entries = mgr.export_for_table(scores_table_key())[0].entries.clone();

    let mut restored = SortedIndexManager::new();
    restored.restore(0, 1, def(), &entries);

    let now = 1_500;
    assert_eq!(restored.count(0, 1, "lb", now), Some(3));
    assert_eq!(restored.rank(0, 1, "lb", b"int", now), Some(1));
    assert_eq!(restored.rank(0, 1, "lb", b"float", now), Some(2));
    assert_eq!(restored.rank(0, 1, "lb", b"iso", now), Some(3));
    assert_eq!(restored.rank(0, 1, "lb", b"before", now), None);
    assert_eq!(restored.rank(0, 1, "lb", b"after", now), None);
}
