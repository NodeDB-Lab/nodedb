use super::*;

#[test]
fn the_oldest_open_snapshot_holds_until_it_closes() {
    let board = Arc::new(SnapshotBoard::new());
    let registry = ActiveSnapshots::new(Arc::clone(&board));
    assert_eq!(registry.oldest(), None);
    let older = registry.register(100);
    let newer = registry.register(200);
    assert_eq!(registry.oldest(), Some(100));
    assert_eq!(board.local_oldest(), Some(100), "the board sees it");
    drop(older);
    assert_eq!(registry.oldest(), Some(200));
    drop(newer);
    assert_eq!(registry.oldest(), None);
    assert_eq!(board.local_oldest(), None);
}

#[test]
fn two_snapshots_at_one_cut_close_apart() {
    let registry = ActiveSnapshots::new(Arc::new(SnapshotBoard::new()));
    let first = registry.register(7);
    let second = registry.register(7);
    drop(first);
    assert_eq!(registry.oldest(), Some(7));
    drop(second);
    assert_eq!(registry.oldest(), None);
}

/// An open snapshot holds the wall clock until its cut is pinned.
#[test]
fn an_open_snapshot_holds_its_open_instant_until_pinned() {
    let registry = ActiveSnapshots::new(Arc::new(SnapshotBoard::new()));
    let before = nodedb_types::wall_now_ns_i64();
    let mut guard = registry.open();
    let held = registry.oldest().expect("open");
    assert!(held >= before);
    guard.pin(held + 1_000);
    assert_eq!(registry.oldest(), Some(held + 1_000));
    assert_eq!(guard.cut(), held + 1_000);
}
