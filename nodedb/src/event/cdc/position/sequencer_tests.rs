use super::*;

fn none() -> Option<PartitionTail> {
    None
}

fn entry(index: u64) -> IndexSource {
    IndexSource::Replicated { epoch: 0, index }
}

#[test]
fn events_of_one_write_take_consecutive_ordinals() {
    let sequencer = PositionSequencer::new();
    assert_eq!(
        sequencer.next(0, entry(7), 70, none),
        CdcOffset::data_event(0, 7, 1)
    );
    assert_eq!(
        sequencer.next(0, entry(7), 70, none),
        CdcOffset::data_event(0, 7, 2)
    );
    assert_eq!(
        sequencer.next(0, entry(8), 71, none),
        CdcOffset::data_event(0, 8, 1)
    );
}

#[test]
fn partitions_number_independently() {
    let sequencer = PositionSequencer::new();
    sequencer.next(0, entry(7), 70, none);
    assert_eq!(
        sequencer.next(1, entry(7), 70, none),
        CdcOffset::data_event(0, 7, 1)
    );
}

#[test]
fn an_unmapped_event_joins_the_current_write() {
    let sequencer = PositionSequencer::new();
    sequencer.next(0, entry(9), 90, none);
    assert_eq!(
        sequencer.next(0, IndexSource::Unmapped, 95, none),
        CdcOffset::data_event(0, 9, 2)
    );
}

#[test]
fn a_seeded_partition_continues_the_record_it_stopped_in() {
    let sequencer = PositionSequencer::new();
    // The buffer holds the correction of the second event of write 12,
    // from local record 500.
    let seed = || {
        Some(PartitionTail {
            position: CdcOffset::data_event(0, 12, 2).correction(),
            record_lsn: 500,
        })
    };
    assert_eq!(
        sequencer.next(0, entry(12), 500, seed),
        CdcOffset::data_event(0, 12, 3)
    );
}

#[test]
fn a_reapplied_entry_restarts_at_its_first_position() {
    let sequencer = PositionSequencer::new();
    let seed = || {
        Some(PartitionTail {
            position: CdcOffset::data_event(0, 12, 2),
            record_lsn: 500,
        })
    };
    // Entry 12 applied again after a restart writes record 900.
    assert_eq!(
        sequencer.next(0, entry(12), 900, seed),
        CdcOffset::data_event(0, 12, 1)
    );
    assert_eq!(
        sequencer.next(0, entry(12), 900, none),
        CdcOffset::data_event(0, 12, 2)
    );
}

#[test]
fn two_replicas_that_see_the_same_writes_assign_the_same_positions() {
    let leader = PositionSequencer::new();
    let follower = PositionSequencer::new();
    let writes = [(4, 1), (5, 3), (6, 2)];
    for (index, events) in writes {
        for _ in 0..events {
            // Each replica holds the entry at its own local WAL LSN.
            assert_eq!(
                leader.next(2, entry(index), index * 10, none),
                follower.next(2, entry(index), index * 1_000, none)
            );
        }
    }
}

#[test]
fn a_group_move_never_makes_positions_go_backwards() {
    let sequencer = PositionSequencer::new();
    let before = sequencer.next(4, entry(9_000), 1, none);
    // The new group numbers its log from a low index, in a higher epoch.
    let after = sequencer.next(
        4,
        IndexSource::Replicated {
            epoch: 55,
            index: 3,
        },
        2,
        none,
    );
    assert!(after > before);
    assert_eq!(after, CdcOffset::data_event(55, 3, 1));
}
