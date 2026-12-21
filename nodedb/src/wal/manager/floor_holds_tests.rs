use super::*;

#[test]
fn the_lowest_live_hold_clamps_truncation() {
    let holds = WalFloorHolds::default();
    assert_eq!(holds.clamp(Lsn::new(50)), Lsn::new(50));
    let high = holds.hold(Lsn::new(30));
    let low = holds.hold(Lsn::new(10));
    assert_eq!(holds.clamp(Lsn::new(50)), Lsn::new(10));
    assert_eq!(holds.clamp(Lsn::new(5)), Lsn::new(5));
    drop(low);
    assert_eq!(holds.clamp(Lsn::new(50)), Lsn::new(30));
    drop(high);
    assert_eq!(holds.lowest(), None);
}

/// A checkpoint hold keeps its floor until a checkpoint passes the LSN
/// it names, and only then.
#[test]
fn a_checkpoint_hold_releases_once_a_checkpoint_passes_its_lsn() {
    let holds = WalFloorHolds::default();
    holds.hold_until_checkpoint(Lsn::new(10), Lsn::new(40));
    holds.hold_until_checkpoint(Lsn::new(10), Lsn::new(40));
    assert_eq!(holds.clamp(Lsn::new(30)), Lsn::new(10));
    assert_eq!(holds.clamp(Lsn::new(40)), Lsn::new(10));
    assert_eq!(holds.lowest(), Some(Lsn::new(10)));
    assert_eq!(holds.clamp(Lsn::new(41)), Lsn::new(41));
    assert_eq!(holds.lowest(), None);
}

#[test]
fn active_count_tracks_guarded_and_checkpoint_holds() {
    let holds = WalFloorHolds::default();
    assert_eq!(holds.active_count(), 0);
    let h1 = holds.hold(Lsn::new(10));
    assert_eq!(holds.active_count(), 1);
    holds.hold_until_checkpoint(Lsn::new(20), Lsn::new(30));
    assert_eq!(holds.active_count(), 2);
    drop(h1);
    assert_eq!(holds.active_count(), 1);
    assert_eq!(holds.clamp(Lsn::new(31)), Lsn::new(31));
    assert_eq!(holds.active_count(), 0);
}
