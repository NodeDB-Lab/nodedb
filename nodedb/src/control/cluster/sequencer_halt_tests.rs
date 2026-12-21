use super::*;

fn halt(found_epoch: u64) -> SequencerHalt {
    SequencerHalt {
        expected_epoch: 7,
        found_epoch,
        txns_in_batch: 2,
        raft_index: 41,
    }
}

#[test]
fn marker_starts_clear() {
    let marker = SequencerHaltMarker::default();
    assert!(!marker.is_halted());
    assert!(marker.report().is_none());
}

fn apply_halt(vshard_id: u32) -> CalvinApplyHalt {
    CalvinApplyHalt {
        vshard_id,
        epoch: 9,
        position: 1,
        reason: "redo_apply_failed",
        step: "redo_apply",
        error: "redo install did not become durable".to_string(),
    }
}

#[test]
fn apply_marker_keeps_the_first_recorded_halt() {
    let marker = SequencerHaltMarker::default();
    assert!(!marker.apply_halt().is_halted());
    marker.apply_halt().record(apply_halt(3));
    marker.apply_halt().record(apply_halt(4));
    assert!(marker.apply_halt().is_halted());
    assert_eq!(marker.apply_halt().report().map(|h| h.vshard_id), Some(3));
    assert!(
        !marker.is_halted(),
        "a scheduler halt leaves the sequencer halt clear"
    );
}

#[test]
fn marker_keeps_the_first_recorded_halt() {
    let marker = SequencerHaltMarker::default();
    marker.record(halt(3));
    marker.record(halt(4));
    assert!(marker.is_halted());
    assert_eq!(marker.report().map(|h| h.found_epoch), Some(3));
}
