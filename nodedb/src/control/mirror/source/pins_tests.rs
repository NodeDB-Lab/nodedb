use nodedb_types::MirrorGroupPosition;

use super::*;

fn pin(link_id: u64, positions: &[(u64, u64)], acked_ms: u64) -> MirrorPin {
    MirrorPin {
        link_id,
        client: "dr".to_string(),
        database: 1024,
        positions: positions
            .iter()
            .map(|(group_id, log_index)| MirrorGroupPosition {
                group_id: *group_id,
                log_index: *log_index,
            })
            .collect(),
        acked_ms,
        state: MirrorPinState::Live,
        mode: nodedb_types::MirrorMode::Async,
        acked_ordinal: 0,
    }
}

/// A sync link joins the wait at its first cut, stays after it expires, and
/// leaves when its source drops.
#[test]
fn a_sync_pin_holds_writes_from_its_first_cut() {
    let table = MirrorPinTable::default();
    let sync = MirrorPin {
        mode: nodedb_types::MirrorMode::Sync,
        ..pin(1, &[], 5)
    };
    table.apply(&sync);
    assert!(!table.holds_sync(1024), "no cut to confirm with yet");
    table.apply(&MirrorPin {
        acked_ordinal: 100,
        ..sync.clone()
    });
    assert!(table.holds_sync(1024));
    assert!(table.sync_confirmed(1024, 100));
    assert!(!table.sync_confirmed(1024, 101));
    assert!(!table.holds_sync(2048));

    table.apply(&MirrorPin {
        state: MirrorPinState::Expired,
        ..sync
    });
    assert!(table.holds_sync(1024), "no silent downgrade");
    assert!(!table.sync_confirmed(1024, 101));
    table.source_dropped(1024);
    assert!(!table.holds_sync(1024));
}

fn status(group_id: u64, retained_bytes: u64, entries: u64, last_applied: u64) -> GroupStatus {
    GroupStatus {
        group_id,
        role: "Leader".to_string(),
        leader_id: 1,
        term: 1,
        commit_index: last_applied,
        last_applied,
        last_log_index: entries,
        snapshot_index: 0,
        retained_bytes,
        replica_state: nodedb_raft::ReplicaState::Whole,
        member_count: 1,
        learner_count: 0,
        vshard_count: 1,
    }
}

fn tuning(max_bytes: u64) -> MirrorTuning {
    MirrorTuning {
        cut_interval_ms: 1_000,
        max_pinned_bytes_per_group: max_bytes,
        max_pin_age_secs: 100,
        sync_timeout_ms: 1_000,
    }
}

#[test]
fn the_lowest_live_pin_binds_and_a_new_pin_holds_the_whole_log() {
    let table = MirrorPinTable::default();
    let ceiling = table.ceiling_for(1);
    assert_eq!(ceiling.load(Ordering::Acquire), u64::MAX);
    table.apply(&pin(1, &[(1, 40)], 5));
    table.apply(&pin(2, &[(1, 30)], 5));
    assert_eq!(ceiling.load(Ordering::Acquire), 30);
    table.apply(&pin(3, &[], 5));
    assert_eq!(ceiling.load(Ordering::Acquire), 0);
    table.remove(3);
    assert_eq!(ceiling.load(Ordering::Acquire), 30);
}

/// An expiry releases compaction at once, and a late ack never holds again.
#[test]
fn an_expired_pin_releases_its_hold() {
    let table = MirrorPinTable::default();
    let ceiling = table.ceiling_for(1);
    table.apply(&pin(1, &[(1, 40)], 5));
    table.apply(&MirrorPin {
        state: MirrorPinState::Expired,
        ..pin(1, &[], 6)
    });
    assert_eq!(ceiling.load(Ordering::Acquire), u64::MAX);
    table.apply(&pin(1, &[(1, 50)], 7));
    assert_eq!(ceiling.load(Ordering::Acquire), u64::MAX);
    assert!(!table.any_live());
}

#[test]
fn a_database_drop_releases_its_pins() {
    let table = MirrorPinTable::default();
    let ceiling = table.ceiling_for(1);
    table.apply(&pin(1, &[(1, 40)], 5));
    table.source_dropped(1024);
    assert_eq!(ceiling.load(Ordering::Acquire), u64::MAX);
    assert_eq!(
        table.get(1).map(|held| held.state),
        Some(MirrorPinState::SourceDropped)
    );
}

#[test]
fn a_pin_past_its_age_expires() {
    let pins = [pin(1, &[(1, 40)], 1_000), pin(2, &[(1, 40)], 90_000)];
    assert_eq!(
        pins_to_expire(&pins, &[], 101_001, &tuning(u64::MAX)),
        vec![1]
    );
}

/// The bound counts what `retained_bytes` leaves out. A million empty
/// entries hold no data bytes and still cost real memory.
#[test]
fn the_byte_bound_charges_each_entrys_overhead() {
    let per_entry = std::mem::size_of::<LogEntry>() as u64 + ENTRY_ALLOCATION_BYTES;
    let small = status(1, 0, 1_000_000, 1_000_000);
    assert_eq!(retained_cost(&small), per_entry * 1_000_000);
    let pins = [pin(1, &[(1, 5)], 100_000)];
    assert_eq!(
        pins_to_expire(&pins, &[small], 100_000, &tuning(per_entry * 1_000)),
        vec![1]
    );
}

#[test]
fn the_byte_bound_expires_the_lowest_pin_only() {
    let pins = [pin(1, &[(1, 40)], 100_000), pin(2, &[(1, 90)], 100_000)];
    let over = status(1, 2_000, 100, 100);
    assert_eq!(
        pins_to_expire(&pins, &[over], 100_000, &tuning(1_000)),
        vec![1]
    );
}

/// A log the pins do not hold back shrinks on its own.
#[test]
fn a_pin_past_the_applied_index_expires_nothing() {
    let pins = [pin(1, &[(1, 100)], 100_000)];
    let over = status(1, 2_000, 100, 100);
    assert!(pins_to_expire(&pins, &[over], 100_000, &tuning(1_000)).is_empty());
}

#[test]
fn a_stopped_pin_never_expires_again() {
    let stopped = MirrorPin {
        state: MirrorPinState::Expired,
        ..pin(1, &[(1, 1)], 0)
    };
    assert!(
        pins_to_expire(
            &[stopped],
            &[status(1, 9_000, 100, 100)],
            u64::MAX,
            &tuning(1)
        )
        .is_empty()
    );
}

#[test]
fn a_catalog_load_replaces_the_table() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    catalog
        .raise_mirror_pin(&pin(1, &[(1, 40)], 5))
        .expect("raise");
    let table = MirrorPinTable::default();
    let ceiling = table.ceiling_for(1);
    table.apply(&pin(9, &[(1, 1)], 5));
    table.load_from_catalog(&catalog).expect("load");
    assert!(table.get(9).is_none());
    assert_eq!(ceiling.load(Ordering::Acquire), 40);
}

#[test]
fn an_oversized_sequencer_group_never_expires_live_pins() {
    let pins = [pin(1, &[(1, 100)], 100_000)];
    let oversized_sequencer = status(SEQUENCER_GROUP_ID, 2_000, 100, 100);
    assert!(pins_to_expire(&pins, &[oversized_sequencer], 100_000, &tuning(1_000)).is_empty());
}
