use nodedb_types::Surrogate;

use super::*;

const NOW: u64 = 1_000_000;

fn engine() -> KvEngine {
    KvEngine::new(NOW, 16, 0.75, 4, 64, 1000, 1024)
}

fn version(sys_from: i64, sys_to: i64, value: &[u8]) -> HistoryVersion {
    HistoryVersion {
        sys_from,
        sys_to,
        value: value.to_vec(),
        expire_at_ms: 0,
        surrogate: Surrogate::new(3),
    }
}

fn history(e: &KvEngine) -> Vec<(i64, i64)> {
    e.key_history(0, 1, "c", b"k")
        .iter()
        .map(|v| (v.sys_from, v.sys_to))
        .collect()
}

#[test]
fn disjoint_versions_merge_and_a_re_restore_installs_nothing() {
    let mut e = engine();
    e.restore_key_history(0, 1, "c", b"k", vec![version(10, 20, b"a")])
        .expect("merge");
    e.restore_key_history(
        0,
        1,
        "c",
        b"k",
        vec![version(10, 20, b"a"), version(30, 40, b"b")],
    )
    .expect("merge");
    assert_eq!(history(&e), vec![(10, 20), (30, 40)]);
}

#[test]
fn an_overlapping_version_refuses_the_whole_restore() {
    let mut e = engine();
    e.restore_key_history(0, 1, "c", b"k", vec![version(10, 20, b"a")])
        .expect("merge");
    let refused = e
        .restore_key_history(
            0,
            1,
            "c",
            b"k",
            vec![version(50, 60, b"x"), version(15, 25, b"y")],
        )
        .expect_err("overlap");
    let crate::engine::kv::KvRestoreHistoryError::Overlap(refused) = refused else {
        panic!("expected overlap, got {refused:?}");
    };
    assert_eq!((refused.held_from, refused.held_to), (10, 20));
    assert_eq!(refused.key, "k");
    assert_eq!(history(&e), vec![(10, 20)], "nothing is written");
}

#[test]
fn a_different_version_at_the_same_start_is_refused() {
    let mut e = engine();
    e.restore_key_history(0, 1, "c", b"k", vec![version(10, 20, b"a")])
        .expect("merge");
    assert!(
        e.restore_key_history(0, 1, "c", b"k", vec![version(10, 20, b"other")])
            .is_err()
    );
    assert!(
        e.restore_key_history(0, 1, "c", b"k", vec![version(10, 15, b"a")])
            .is_err(),
        "a shorter interval at the same start is another version"
    );
}

#[test]
fn a_version_overlapping_the_live_row_or_another_restored_one_is_refused() {
    let mut e = engine();
    let scope = e.open_write_scope(Some(100));
    e.put(crate::engine::kv::KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"k",
        value: b"live",
        ttl_ms: 0,
        now_ms: NOW,
        surrogate: Surrogate::new(3),
    })
    .expect("put");
    e.close_write_scope(scope);
    let live = e
        .restore_key_history(0, 1, "c", b"k", vec![version(90, 110, b"a")])
        .expect_err("overlaps the live row");
    let crate::engine::kv::KvRestoreHistoryError::Overlap(live) = live else {
        panic!("expected overlap, got {live:?}");
    };
    assert_eq!((live.held_from, live.held_to), (100, i64::MAX));
    assert!(
        e.restore_key_history(
            0,
            1,
            "c",
            b"k",
            vec![version(10, 30, b"a"), version(20, 40, b"b")]
        )
        .is_err()
    );
    e.restore_key_history(0, 1, "c", b"k", vec![version(90, 100, b"a")])
        .expect("ends where the live row starts");
}
