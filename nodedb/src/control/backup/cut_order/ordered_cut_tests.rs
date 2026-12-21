use super::*;

#[test]
fn a_cut_round_trips_through_its_marker() {
    let cut = OrderedCut {
        hlc: 7,
        restore_point: 3,
        capture: Some(CutCaptureRequest {
            request_id: 11,
            database_id: 2,
            tenants: vec![1, 4],
        }),
        mirror: None,
    };
    let back = OrderedCut::from_marker(7, 3, &cut.to_wire());
    assert_eq!(back, cut);
    assert_eq!(
        back.key(),
        CutKey {
            hlc: 7,
            restore_point: 3,
            capture: 11,
            mirror: 0,
        }
    );
    let plain = OrderedCut {
        hlc: 7,
        restore_point: 0,
        capture: None,
        mirror: None,
    };
    assert_eq!(plain.key().capture, 0);
    assert_ne!(plain.key(), cut.key(), "the capture keeps two cuts apart");
}

/// A mirror cut carries its mark through the marker and the snapshot, and
/// never shares a key with a backup's cut at the same watermark.
#[test]
fn a_mirror_cut_keeps_its_mark_and_its_own_key() {
    let mark = MirrorCutMark {
        seq: 9,
        cap_ordinal: 5,
        metadata_index: 4,
        surrogate_hwm: 3,
    };
    let cut = OrderedCut {
        hlc: 7,
        restore_point: 0,
        capture: None,
        mirror: Some(mark),
    };
    assert_eq!(OrderedCut::from_marker(7, 0, &cut.to_wire()), cut);
    assert_eq!(OrderedCut::from_covered(&cut.covered_at(40)), cut);
    let backup = OrderedCut {
        mirror: None,
        ..cut.clone()
    };
    assert_ne!(cut.key(), backup.key());
    let floors = vec![MirrorCalvinFloor {
        vshard: 2,
        epoch: 3,
    }];
    let ReplicatedWrite::CutBarrier { mirror, .. } = cut.barrier_write(floors.clone()) else {
        panic!("a cut's write is a barrier");
    };
    assert_eq!(
        mirror,
        Some(MirrorBarrier {
            mark,
            calvin_floors: floors,
        })
    );
}

#[test]
fn a_cut_round_trips_through_a_snapshot() {
    let cut = OrderedCut {
        hlc: 7,
        restore_point: 3,
        capture: Some(CutCaptureRequest {
            request_id: 11,
            database_id: 2,
            tenants: vec![1],
        }),
        mirror: None,
    };
    let covered = cut.covered_at(40);
    assert_eq!(covered.log_index, 40);
    assert_eq!(OrderedCut::from_covered(&covered), cut);
}

#[test]
fn the_hold_outlasts_the_proposal_window_by_the_skew_margin() {
    let window = CutWindow::of(1_000, Duration::from_secs(30));
    assert_eq!(window.propose_until, 1_000 + 60_000_000_000);
    assert_eq!(
        window.hold_until - window.propose_until,
        nanos(CLOCK_SKEW_MARGIN)
    );
}
