use std::sync::atomic::{AtomicU64, Ordering};

use super::*;

#[test]
fn an_empty_registry_has_floor_zero() {
    assert_eq!(OutcomeFloor::new().floor(), Lsn::ZERO);
}

#[test]
fn the_floor_never_passes_an_open_window() {
    let floor = OutcomeFloor::new();
    let early = floor.open_write();
    early.note_minted(Lsn::new(10));
    let late = floor.open_write();
    late.note_minted(Lsn::new(11));
    late.settle();
    assert!(
        floor.floor() < Lsn::new(10),
        "the open window at 10 holds F"
    );
    early.settle();
    assert_eq!(floor.floor(), Lsn::new(11));
}

#[test]
fn the_floor_advances_when_windows_settle() {
    let floor = OutcomeFloor::new();
    let first = floor.open_write();
    first.note_minted(Lsn::new(5));
    first.settle();
    assert_eq!(floor.floor(), Lsn::new(5));
    let second = floor.open_write();
    second.note_minted(Lsn::new(9));
    assert_eq!(floor.floor(), Lsn::new(5));
    second.settle();
    assert_eq!(floor.floor(), Lsn::new(9));
}

#[test]
fn a_window_opened_before_its_mint_holds_the_floor_below_the_mint() {
    let floor = OutcomeFloor::new();
    let done = floor.open_write();
    done.note_minted(Lsn::new(3));
    done.settle();
    let pending = floor.open_write();
    assert_eq!(floor.floor(), Lsn::new(3));
    pending.note_minted(Lsn::new(4));
    assert_eq!(floor.floor(), Lsn::new(3));
    pending.settle();
}

#[test]
fn a_dropped_window_holds_the_floor() {
    let floor = OutcomeFloor::new();
    let before = floor.open_write();
    before.note_minted(Lsn::new(6));
    before.settle();
    let lost = floor.open_write();
    lost.note_minted(Lsn::new(7));
    drop(lost);
    let later = floor.open_write();
    later.note_minted(Lsn::new(8));
    later.settle();
    assert_eq!(floor.floor(), Lsn::new(6));
}

#[test]
fn a_dropped_window_counts_as_a_leak() {
    let floor = OutcomeFloor::new();
    assert_eq!(floor.leaked_windows(), 0);
    drop(floor.open_write());
    assert_eq!(floor.leaked_windows(), 1);
    floor.open_write().settle();
    floor.open_write().hold();
    assert_eq!(
        floor.leaked_windows(),
        1,
        "a settled or held window is not a leak"
    );
}

#[test]
fn a_held_window_holds_the_floor() {
    let floor = OutcomeFloor::new();
    let before = floor.open_write();
    before.note_minted(Lsn::new(4));
    before.settle();
    let held = floor.open_write();
    held.note_minted(Lsn::new(5));
    held.hold();
    let later = floor.open_write();
    later.note_minted(Lsn::new(6));
    later.settle();
    assert_eq!(floor.floor(), Lsn::new(4));
}

#[test]
fn a_window_open_past_the_bound_reports_a_stuck_floor() {
    let floor = OutcomeFloor::new();
    assert!(floor.stuck(Duration::ZERO).is_none(), "no open window");
    let window = floor.open_write();
    window.note_minted(Lsn::new(3));
    std::thread::sleep(Duration::from_millis(2));
    let stuck = floor
        .stuck(Duration::ZERO)
        .expect("the window is older than a zero bound");
    assert_eq!(stuck.horizon, Lsn::new(1));
    assert_eq!(stuck.floor, Lsn::ZERO);
    assert_eq!(stuck.open_windows, 1);
    assert!(floor.oldest_open_for() > Duration::ZERO);
    assert!(
        floor.stuck(Duration::from_secs(3600)).is_none(),
        "a young window is inside the bound"
    );
    window.settle();
    assert!(floor.stuck(Duration::ZERO).is_none());
    assert_eq!(floor.oldest_open_for(), Duration::ZERO);
}

/// A held window stays open by design. It never makes the floor stuck,
/// and the held count reports it.
#[test]
fn a_held_window_is_counted_and_never_stuck() {
    let floor = OutcomeFloor::new();
    let held = floor.open_write();
    held.note_minted(Lsn::new(3));
    held.hold();
    std::thread::sleep(Duration::from_millis(2));
    assert_eq!(floor.held_windows(), 1);
    assert!(floor.stuck(Duration::ZERO).is_none());
    assert_eq!(floor.oldest_open_for(), Duration::ZERO);

    let open = floor.open_write();
    std::thread::sleep(Duration::from_millis(2));
    let stuck = floor
        .stuck(Duration::ZERO)
        .expect("the window that is not held is older than a zero bound");
    assert_eq!(stuck.open_windows, 1);
    open.settle();
    assert!(floor.stuck(Duration::ZERO).is_none());
}

#[test]
fn an_existing_record_the_floor_passed_opens_no_window() {
    let floor = OutcomeFloor::new();
    let window = floor.open_write();
    window.note_minted(Lsn::new(8));
    window.settle();
    assert_eq!(
        floor.open_existing(Lsn::new(8)).err(),
        Some(ResendRefusal::BelowFloor)
    );
    let resent = floor
        .open_existing(Lsn::new(9))
        .expect("the floor has not passed 9");
    assert_eq!(floor.floor(), Lsn::new(8));
    resent.settle();
    assert_eq!(floor.floor(), Lsn::new(9));
}

/// A held window keeps the floor down for the rest of the process. The
/// closed LSNs above it stay a bounded number of ranges however many
/// records close, and each stays refused.
#[test]
fn closed_lsns_stay_bounded_while_a_window_is_held() {
    let floor = OutcomeFloor::new();
    floor.open_dispatched(Lsn::new(10)).hold();
    for lsn in 11..5_011u64 {
        floor.open_dispatched(Lsn::new(lsn)).settle();
    }
    assert_eq!(
        floor.floor(),
        Lsn::new(9),
        "the held window keeps the floor down"
    );
    assert!(
        floor.lock().closed.range_count() <= 2,
        "closed LSNs must stay bounded while a window is held"
    );
    assert_eq!(
        floor.open_existing(Lsn::new(2_500)).err(),
        Some(ResendRefusal::Closed)
    );
    assert_eq!(
        floor.open_existing(Lsn::new(10)).err(),
        Some(ResendRefusal::Owned),
        "the held window still owns its record"
    );
}

#[test]
fn a_dispatched_window_holds_the_floor_below_its_lsn() {
    let floor = OutcomeFloor::new();
    let dispatched = floor.open_dispatched(Lsn::new(20));
    assert_eq!(floor.floor(), Lsn::new(19));
    dispatched.settle();
    assert_eq!(floor.floor(), Lsn::new(20));
}

#[test]
fn a_dispatched_window_below_the_floor_does_not_lower_it() {
    let floor = OutcomeFloor::new();
    let window = floor.open_write();
    window.note_minted(Lsn::new(30));
    window.settle();
    assert_eq!(floor.floor(), Lsn::new(30));
    let late = floor.open_dispatched(Lsn::new(12));
    assert_eq!(floor.floor(), Lsn::new(30), "the floor never decreases");
    late.settle();
}

/// Writers mint from a shared counter the way the WAL does, each inside a
/// window. A reader samples the floor while they run. No sampled floor may
/// reach an LSN whose window was still open when the sample was taken.
#[test]
fn concurrent_writers_never_see_the_floor_pass_their_open_window() {
    let floor = OutcomeFloor::new();
    let wal = Arc::new(AtomicU64::new(1));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let floor = Arc::clone(&floor);
            let wal = Arc::clone(&wal);
            std::thread::spawn(move || {
                for _ in 0..500 {
                    let window = floor.open_write();
                    let lsn = Lsn::new(wal.fetch_add(1, Ordering::SeqCst));
                    window.note_minted(lsn);
                    let seen = floor.floor();
                    assert!(seen < lsn, "floor {seen:?} passed open lsn {lsn:?}");
                    window.settle();
                }
            })
        })
        .collect();
    let mut last = Lsn::ZERO;
    for _ in 0..2000 {
        let seen = floor.floor();
        assert!(
            seen >= last,
            "the floor went back from {last:?} to {seen:?}"
        );
        last = seen;
    }
    for writer in writers {
        writer.join().expect("writer thread");
    }
    let minted = wal.load(Ordering::SeqCst) - 1;
    assert_eq!(floor.floor(), Lsn::new(minted), "every window settled");
}
