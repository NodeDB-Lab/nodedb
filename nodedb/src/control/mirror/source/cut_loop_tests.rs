use super::*;

#[test]
fn a_later_term_numbers_above_every_earlier_cut() {
    let mut numbers = CutNumbers::default();
    let first = numbers.next(3);
    let second = numbers.next(3);
    assert!(second > first);
    let new_leader = numbers.next(4);
    assert!(new_leader > second);
    assert_eq!(new_leader, (4 << SEQ_COUNT_BITS) | 1);
}

/// Two mirror cuts at one clock reading get two markers, so the second
/// never resolves on the first's passed marker.
#[test]
fn two_mirror_cuts_never_share_a_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("mirror.wal")).expect("open wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let lead = nodedb_types::wall_now_ns().saturating_add(60_000_000_000);
    state.hlc_clock.update(nodedb_types::Hlc::new(lead, 0));
    let first = mirror_cut_watermark(&state);
    state.calvin.cuts.register(1);
    state.calvin.cuts.note_passed(1, first);
    let second = mirror_cut_watermark(&state);
    assert_ne!(first, second, "two mirror cuts share one marker");
    assert!(first >= lead && second.abs_diff(lead) < 1_000_000);
    assert_eq!(state.calvin.cuts.lagging(second), vec![1]);
}

#[test]
fn pin_pass_filters_sequencer_group_from_statuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rt = nodedb_cluster::routing::RoutingTable::uniform(1, &[1], 1);
    let mut mr = nodedb_cluster::MultiRaft::new(1, rt, dir.path().join("raft"));
    mr.add_group(METADATA_GROUP_ID, vec![])
        .expect("add metadata group");
    mr.add_group(SEQUENCER_GROUP_ID, vec![])
        .expect("add sequencer group");

    let mut statuses = mr.group_statuses();
    assert!(statuses.iter().any(|s| s.group_id == SEQUENCER_GROUP_ID));
    filter_pin_statuses(&mut statuses);
    assert!(statuses.iter().all(|s| s.group_id != SEQUENCER_GROUP_ID));
    assert!(statuses.iter().any(|s| s.group_id == METADATA_GROUP_ID));

    let pins = [MirrorPin {
        link_id: 1,
        client: "dr".to_string(),
        database: 1024,
        positions: vec![nodedb_types::MirrorGroupPosition {
            group_id: 1,
            log_index: 100,
        }],
        acked_ms: 100_000,
        state: MirrorPinState::Live,
        mode: nodedb_types::MirrorMode::Async,
        acked_ordinal: 0,
    }];
    let mut oversized = vec![nodedb_cluster::GroupStatus {
        group_id: SEQUENCER_GROUP_ID,
        role: "Leader".to_string(),
        leader_id: 1,
        term: 1,
        commit_index: 100,
        last_applied: 100,
        last_log_index: 100,
        snapshot_index: 0,
        retained_bytes: 2_000,
        replica_state: nodedb_raft::ReplicaState::Whole,
        member_count: 1,
        learner_count: 0,
        vshard_count: 1,
    }];
    filter_pin_statuses(&mut oversized);
    let tuning = nodedb_types::config::tuning::MirrorTuning {
        cut_interval_ms: 1_000,
        max_pinned_bytes_per_group: 1_000,
        max_pin_age_secs: 100,
        sync_timeout_ms: 1_000,
    };
    assert!(pins_to_expire(&pins, &oversized, 100_000, &tuning).is_empty());
}
