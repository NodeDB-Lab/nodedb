use super::*;

#[test]
fn a_transaction_after_a_marker_commits_above_its_watermark() {
    let mut floors = CutFloors::default();
    assert!(!floors.receive(5_000_000_000, Some(7), None));
    assert_eq!(
        floors.commit_hlc(7, 1),
        NANOS_PER_MILLI,
        "epoch 7 came before"
    );
    assert_eq!(floors.commit_hlc(8, 1), 5_000_000_001, "epoch 8 came after");
    assert_eq!(
        floors.commit_hlc(8, 9_000),
        9_000 * NANOS_PER_MILLI,
        "a later creation instant stands"
    );
}

#[test]
fn a_floor_far_past_the_epoch_instant_does_not_stamp_the_transaction() {
    let mut floors = CutFloors::default();
    floors.receive(5_000_000_000, Some(3), None);
    floors.receive(17_000_000_000_000_000_000, Some(5), None);
    let created_ms = 1_797_000_000_000;
    assert_eq!(
        floors.commit_hlc(6, created_ms),
        created_ms as u64 * NANOS_PER_MILLI,
        "the far floor is dropped and the epoch keeps its instant"
    );
    assert_eq!(
        floors.commit_hlc(4, 1),
        5_000_000_001,
        "a floor near the epoch instant still stamps"
    );
}

#[test]
fn a_far_floor_does_not_drop_a_near_one() {
    let created_ms: i64 = 1_797_000_000_000;
    let created = created_ms as u64 * NANOS_PER_MILLI;
    let mut floors = CutFloors::default();
    floors.receive(created + 1_000_000_000, Some(3), None);
    floors.receive(17_000_000_000_000_000_000, Some(4), None);
    assert_eq!(
        floors.commit_hlc(5, created_ms),
        created + 1_000_000_001,
        "the near floor still stamps the transaction"
    );
}

#[test]
fn a_floor_past_the_accepted_skew_does_not_stamp() {
    let created_ms: i64 = 1_797_000_000_000;
    let created = created_ms as u64 * NANOS_PER_MILLI;
    let mut floors = CutFloors::default();
    floors.receive(created + MAX_FLOOR_LEAD_NS + 1_000, Some(3), None);
    assert_eq!(floors.commit_hlc(4, created_ms), created);
}

#[test]
fn a_marker_passes_once_its_epochs_are_fully_applied() {
    let mut floors = CutFloors::default();
    floors.receive(100, Some(3), None);
    floors.receive(200, Some(5), None);
    assert_eq!(floors.take_passed(|through| through <= 4), vec![100]);
    assert_eq!(
        floors.take_passed(|through| through <= 4),
        Vec::<u64>::new()
    );
    assert_eq!(floors.take_passed(|through| through <= 5), vec![200]);
}

#[test]
fn a_marker_before_any_epoch_passes_at_once_and_raises_every_epoch() {
    let mut floors = CutFloors::default();
    assert!(floors.receive(100, None, None));
    assert_eq!(floors.commit_hlc(0, 0), 101);
    assert!(floors.take_passed(|_| false).is_empty());
}

#[test]
fn folding_keeps_every_later_stamp() {
    let mut floors = CutFloors::default();
    floors.receive(100, Some(3), None);
    floors.receive(50, Some(6), None);
    let before: Vec<u64> = (4..9).map(|epoch| floors.commit_hlc(epoch, 0)).collect();
    floors.fold(4);
    let after: Vec<u64> = (5..9).map(|epoch| floors.commit_hlc(epoch, 0)).collect();
    assert_eq!(&before[1..], &after[..]);
    floors.fold(NOT_YET_APPLIED_EPOCH);
    assert_eq!(floors.commit_hlc(7, 0), 101);
}

/// A near and a far floor fold together. Every later epoch stamps the
/// same before and after the fold, so replicas that fold at different
/// times agree.
#[test]
fn folding_a_far_floor_keeps_the_near_one() {
    let created_ms: i64 = 1_797_000_000_000;
    let created = created_ms as u64 * NANOS_PER_MILLI;
    let near = created + 1_000_000_000;
    let mut floors = CutFloors::default();
    floors.receive(near, Some(3), None);
    floors.receive(17_000_000_000_000_000_000, Some(4), None);
    let before = floors.commit_hlc(5, created_ms);
    floors.fold(4);
    let after = floors.commit_hlc(5, created_ms);
    assert_eq!(before, near + 1, "the near floor stamps before the fold");
    assert_eq!(after, before, "the fold changed the stamp of epoch 5");
    assert_eq!(
        floors.commit_hlc(6, 0),
        17_000_000_000_000_000_001,
        "an epoch with no instant still keeps every floor"
    );
}

/// A far floor received before any epoch does not hide a near one.
#[test]
fn a_far_floor_before_any_epoch_keeps_the_near_one() {
    let created_ms: i64 = 1_797_000_000_000;
    let created = created_ms as u64 * NANOS_PER_MILLI;
    let mut floors = CutFloors::default();
    floors.receive(created + 1_000_000_000, None, None);
    floors.receive(17_000_000_000_000_000_000, None, None);
    assert_eq!(floors.commit_hlc(1, created_ms), created + 1_000_000_001);
}

/// A floor up to twice the accepted skew past the epoch instant still
/// stamps: the marker's HLC and its node's wall clock can each lead.
#[test]
fn a_floor_within_twice_the_accepted_skew_stamps() {
    let created_ms: i64 = 1_797_000_000_000;
    let created = created_ms as u64 * NANOS_PER_MILLI;
    let lead = nodedb_types::MAX_CLOCK_SKEW_NS + 1_000_000;
    let mut floors = CutFloors::default();
    floors.receive(created + lead, Some(3), None);
    assert_eq!(floors.commit_hlc(4, created_ms), created + lead + 1);
}

/// Folded floors below the lowest bound of a later epoch collapse to the
/// highest of them, and no later stamp changes.
#[test]
fn folded_floors_stay_bounded_and_keep_every_later_stamp() {
    let start_ms: i64 = 1_797_000_000_000;
    let mut floors = CutFloors::default();
    // Each marker leads the epoch instant applied before it by 3 s.
    for step in 0..200u64 {
        let instant_ms = start_ms + i64::try_from(step).expect("small") * 1_000;
        let hlc = u64::try_from(instant_ms).expect("positive") * NANOS_PER_MILLI + 3_000_000_000;
        floors.receive(hlc, Some(step), Some(instant_ms));
    }
    let far = 17_000_000_000_000_000_000;
    floors.receive(far, Some(200), Some(start_ms + 199_500));
    let later_ms = start_ms + 200_000;
    let near_top =
        u64::try_from(start_ms + 199_000).expect("positive") * NANOS_PER_MILLI + 3_000_000_001;
    assert_eq!(floors.commit_hlc(201, later_ms), near_top);
    let before: Vec<u64> = [(201, later_ms), (202, later_ms + 9_000), (203, 0)]
        .iter()
        .map(|&(epoch, ms)| floors.commit_hlc(epoch, ms))
        .collect();
    floors.fold(200);
    let after: Vec<u64> = [(201, later_ms), (202, later_ms + 9_000), (203, 0)]
        .iter()
        .map(|&(epoch, ms)| floors.commit_hlc(epoch, ms))
        .collect();
    assert_eq!(before, after, "the fold changed a later stamp");
    assert!(
        floors.folded.len() <= 2,
        "folded floors grow with every marker: {}",
        floors.folded.len()
    );
    assert!(floors.folded.contains(&(far + 1)), "the far floor stays");
}
