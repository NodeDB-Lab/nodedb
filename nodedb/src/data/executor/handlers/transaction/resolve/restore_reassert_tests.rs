use super::*;

/// No stamp while the backup's newest version is the newest. Above a
/// newer destination version the stamp is one above it, and never below
/// the transaction's ordinal.
#[test]
fn the_reassert_stamp_sits_above_the_destinations_newest() {
    let open = i64::MAX;
    assert_eq!(reassert_stamp(100, None, 5_000, open), None);
    assert_eq!(reassert_stamp(100, Some(100), 5_000, open), None);
    assert_eq!(reassert_stamp(100, Some(90), 5_000, open), None);
    assert_eq!(reassert_stamp(100, Some(200), 5_000, open), Some(5_000));
    assert_eq!(reassert_stamp(100, Some(9_000), 5_000, open), Some(9_001));
}

/// A destination version at or below the cut predates the RESTORE: the
/// backup's state is set again above it. A version above the cut is a
/// write that followed the RESTORE: it stays current, in whichever batch
/// its row falls.
#[test]
fn a_write_after_the_restore_cut_stays_current() {
    let cut = 3_000;
    assert_eq!(reassert_stamp(100, Some(2_500), 5_000, cut), Some(5_000));
    assert_eq!(reassert_stamp(100, Some(3_000), 5_000, cut), Some(5_000));
    assert_eq!(reassert_stamp(100, Some(3_001), 5_000, cut), None);
    assert_eq!(reassert_stamp(100, Some(4_000), 5_000, cut), None);
}

/// A restored edge applies at the RESTORE's cut, so a TRUNCATE after
/// the cut hides it and one before leaves it visible. A re-issue with
/// no cut applies at the transaction's ordinal. A batch is admitted
/// after the cut, so its ordinal lies above the cut.
#[test]
fn a_restored_edge_applies_at_the_cut() {
    let applied = 3_005_000;
    let scope = |cut| RestoreScope {
        database_id: DatabaseId::DEFAULT,
        tid: 1,
        applied,
        cut,
    };
    assert_eq!(scope(2_999_999).edge_apply(), 2_999_999);
    assert_eq!(scope(i64::MAX).edge_apply(), applied);
    // A version above the cut stays current for an edge as for a row.
    assert_eq!(scope(2_999_999).reassert_stamp(100, Some(3_000_000)), None);
    assert_eq!(
        scope(2_999_999).reassert_stamp(100, Some(200)),
        Some(applied)
    );
}
