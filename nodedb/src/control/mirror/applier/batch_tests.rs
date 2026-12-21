use super::*;
use crate::control::wal_replication::ReplicatedWrite;
use crate::control::wal_replication::types::MirrorBarrier;

const DB: DatabaseId = DatabaseId::new(1500);

fn write(index: u64, floor: u64) -> MirrorTailEntry {
    let mut entry = ReplicatedEntry::new(
        1,
        DB.as_u64(),
        2,
        ReplicatedWrite::PointPut {
            collection: "docs".into(),
            document_id: format!("d{index}"),
            value: vec![1],
            surrogate: 7,
            resolved_sum_targets: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        },
    );
    entry.metadata_floor = floor;
    MirrorTailEntry {
        index,
        data: entry.encode().expect("encode"),
    }
}

fn barrier(index: u64, seq: u64, metadata_index: u64) -> MirrorTailEntry {
    let entry = ReplicatedEntry::new(
        0,
        0,
        2,
        ReplicatedWrite::CutBarrier {
            hlc: seq * 10,
            restore_point: 0,
            capture: None,
            mirror: Some(MirrorBarrier {
                mark: MirrorCutMark {
                    seq,
                    cap_ordinal: 5,
                    metadata_index,
                    surrogate_hwm: 0,
                },
                calvin_floors: vec![MirrorCalvinFloor {
                    vshard: 2,
                    epoch: 3,
                }],
            }),
        },
    );
    MirrorTailEntry {
        index,
        data: entry.encode().expect("encode"),
    }
}

fn cursor(group: u64, entries: Vec<MirrorTailEntry>, ready_cut: u64) -> GroupCursor {
    let mut cursor = GroupCursor::new(group, 0);
    let next_index = entries.last().map_or(1, |entry| entry.index + 1);
    cursor
        .ingest(
            MirrorTailBatch {
                entries,
                next_index,
                commit_index: next_index,
                source_hlc_ns: 0,
                first_available: 1,
            },
            DB,
            ready_cut,
        )
        .expect("ingest");
    cursor
}

#[test]
fn a_cut_waits_for_every_groups_barrier() {
    let cursors = vec![
        cursor(1, vec![write(1, 0), barrier(2, 7, 0)], 0),
        cursor(2, vec![write(1, 0)], 0),
    ];
    assert_eq!(next_cut(&cursors), None);
    assert!(!wants_fetch(&cursors[0], top_seq(&cursors)));
    assert!(wants_fetch(&cursors[1], top_seq(&cursors)));
}

#[test]
fn a_batch_takes_only_what_sits_before_its_barrier() {
    let mut cursors = vec![
        cursor(1, vec![write(1, 0), barrier(2, 7, 40), write(3, 0)], 0),
        cursor(
            2,
            vec![barrier(1, 7, 40), write(2, 55), barrier(3, 8, 41)],
            0,
        ),
    ];
    assert_eq!(next_cut(&cursors), Some(7));
    let batch = take_cut(&mut cursors, 7).expect("a batch");
    let taken: Vec<(u64, u64)> = batch.entries.iter().map(|e| (e.group, e.index)).collect();
    assert_eq!(taken, vec![(1, 1)]);
    assert_eq!(batch.metadata_target, 40);
    assert_eq!(batch.floors.len(), 2);
    assert_eq!(cursors[0].position, 2);
    assert_eq!(cursors[1].position, 1);
    assert_eq!(next_cut(&cursors), None, "group 1 holds no second barrier");

    cursors[0]
        .ingest(
            MirrorTailBatch {
                entries: vec![barrier(4, 8, 41)],
                next_index: 5,
                commit_index: 5,
                source_hlc_ns: 0,
                first_available: 1,
            },
            DB,
            7,
        )
        .expect("ingest");
    assert_eq!(next_cut(&cursors), Some(8));
    let batch = take_cut(&mut cursors, 8).expect("a batch");
    let taken: Vec<(u64, u64)> = batch.entries.iter().map(|e| (e.group, e.index)).collect();
    assert_eq!(taken, vec![(1, 3), (2, 2)]);
    assert_eq!(batch.metadata_target, 55, "an entry's floor raises it");
}

#[test]
fn a_barrier_at_or_below_the_current_cut_is_ignored() {
    let cursors = vec![cursor(1, vec![barrier(1, 7, 0), barrier(2, 9, 0)], 7)];
    assert_eq!(next_cut(&cursors), Some(9));
}

#[test]
fn a_former_leaders_late_barrier_is_ignored() {
    let cursors = vec![cursor(1, vec![barrier(1, 9, 0), barrier(2, 8, 0)], 0)];
    assert_eq!(next_cut(&cursors), Some(9));
    assert_eq!(cursors[0].barriers.len(), 1);
}

/// A dead source leader placed cut 7 in group 1 only.
#[test]
fn a_partial_cut_folds_into_the_next_one() {
    let mut cursors = vec![
        cursor(
            1,
            vec![write(1, 0), barrier(2, 7, 0), write(3, 0), barrier(4, 8, 0)],
            0,
        ),
        cursor(2, vec![write(1, 0), barrier(2, 8, 0)], 0),
    ];
    assert_eq!(next_cut(&cursors), Some(8));
    let batch = take_cut(&mut cursors, 8).expect("a batch");
    assert_eq!(batch.entries.len(), 3);
    assert_eq!(cursors[0].position, 4);
}

#[test]
fn positions_name_every_group_and_the_metadata_group() {
    let cursors = vec![GroupCursor::new(1, 4), GroupCursor::new(2, 5)];
    let held = positions(&cursors, &MetadataCursor::new(6));
    assert_eq!(held.len(), 3);
    assert!(held.contains(&MirrorGroupPosition {
        group_id: METADATA_GROUP_ID,
        log_index: 6
    }));
    assert_eq!(
        cursors[0].next_index, 5,
        "the tail resumes past its position"
    );
}
