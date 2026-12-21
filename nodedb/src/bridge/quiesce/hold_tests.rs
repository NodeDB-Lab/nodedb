use super::*;

const DB: u64 = 0;

/// Releasing the reclaim path's hold never frees another holder, and a
/// release with no owned hold, as after a restart, touches nothing.
#[test]
fn a_reclaim_release_frees_only_its_own_hold() {
    let q = CollectionQuiesce::new();
    let row = ReclaimOwner::new(DB, 1, "c");
    let other = q.begin_drain(DB, 1, "c");

    q.release_reclaim_hold(&row);
    assert!(q.is_draining(DB, 1, "c"), "no owned hold, nothing released");

    q.ensure_reclaim_hold(&row);
    q.ensure_reclaim_hold(&row);
    q.release_reclaim_hold(&row);
    assert!(
        q.is_draining(DB, 1, "c"),
        "the other holder's drain survives the reclaim release"
    );

    drop(other);
    assert!(!q.is_draining(DB, 1, "c"));
}

/// A second hold handed to the reclaim path is released at once, so
/// one release frees the name.
#[test]
fn a_second_handed_hold_is_released() {
    let q = CollectionQuiesce::new();
    q.begin_drain(DB, 1, "c").hand_to_reclaim();
    q.begin_drain(DB, 1, "c").hand_to_reclaim();
    assert!(q.is_draining(DB, 1, "c"));

    q.release_reclaim_hold(&ReclaimOwner::new(DB, 1, "c"));
    assert!(!q.is_draining(DB, 1, "c"));
}

/// Rows of two collections own separate holds: releasing one row's hold
/// leaves the other's drain in place.
#[test]
fn row_owned_holds_are_keyed_by_row() {
    let q = CollectionQuiesce::new();
    let first = ReclaimOwner::new(DB, 1, "a");
    let second = ReclaimOwner::new(DB, 1, "b");
    q.ensure_reclaim_hold(&first);
    q.ensure_reclaim_hold(&second);

    q.release_reclaim_hold(&first);
    assert!(!q.is_draining(DB, 1, "a"));
    assert!(q.is_draining(DB, 1, "b"));
    assert!(q.has_reclaim_hold(&second));
}
