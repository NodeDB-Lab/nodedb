use std::sync::Arc;

use nodedb_physical::physical_plan::meta::PassiveReadKeyId;
use nodedb_types::{QualifiedCollection, Value};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;
use crate::wal::WalManager;

const VSHARD: u32 = 5;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    (
        SharedState::new(dispatcher, wal).expect("shared state"),
        dir,
    )
}

fn read(passive_vshard: u32, value: i64) -> BarrierEvent {
    BarrierEvent::Read {
        passive_vshard,
        values: vec![(
            PassiveReadKeyId::kv(
                QualifiedCollection::from_stored(
                    nodedb_types::DatabaseId::DEFAULT,
                    "items".to_owned(),
                )
                .expect("bare name"),
                b"k".to_vec(),
            ),
            Value::Integer(value),
        )],
    }
}

/// Saved events fold in order into the row, and the row reloads.
#[test]
fn saved_events_fold_into_the_row() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    let txn = TxnId::new(4, 1);
    save_event(catalog, VSHARD, txn, &read(1, 10)).expect("save");
    save_event(catalog, VSHARD, txn, &BarrierEvent::Timeout).expect("save");
    save_event(catalog, VSHARD, txn, &read(2, 20)).expect("save");
    let mut expected = BarrierLog::default();
    expected.note(read(1, 10));
    expected.note(BarrierEvent::Timeout);
    assert_eq!(load_log(catalog, VSHARD, txn).expect("load"), expected);
    remove_log(catalog, VSHARD, txn).expect("remove");
    assert_eq!(
        load_log(catalog, VSHARD, txn).expect("load"),
        BarrierLog::default()
    );
}

/// Boot rebuilds the buffer from the stored rows: an unfinished txn's
/// events wait as stored, and a finished txn's row is removed.
#[test]
fn boot_rebuilds_the_buffer_from_the_rows() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    let open = TxnId::new(7, 0);
    let done = TxnId::new(6, 0);
    save_event(catalog, VSHARD, open, &read(1, 10)).expect("save");
    save_event(catalog, VSHARD, done, &read(1, 11)).expect("save");
    state
        .calvin
        .applied
        .install(VSHARD, NOT_YET_APPLIED_EPOCH, BTreeSet::from([(6, 0)]));

    assert_eq!(
        restore_at_boot(&state).expect("restore"),
        BTreeSet::from([VSHARD]),
        "boot names the vShards that still hold rows"
    );

    let buffer = state.calvin.read_results.vshard(VSHARD);
    assert_eq!(buffer.waiting_txns(), 1);
    let events = buffer.take(open).expect("the open txn waits");
    assert!(events.stored);
    let mut expected = BarrierLog::default();
    expected.note(read(1, 10));
    assert_eq!(load_log(catalog, VSHARD, open).expect("load"), expected);
    assert!(
        catalog
            .load_calvin_barrier_log(VSHARD, done.epoch, done.position)
            .expect("load")
            .is_none(),
        "the finished txn's row is removed"
    );
}

/// A snapshot carries the rows of unfinished txns, and its install
/// replaces the target's rows and buffer with them.
#[test]
fn a_snapshot_carries_the_rows_of_unfinished_txns() {
    let (builder, _builder_dir) = state();
    let open = TxnId::new(3, 2);
    save_event(builder.credentials.catalog(), VSHARD, open, &read(1, 10)).expect("save");
    save_event(
        builder.credentials.catalog(),
        VSHARD,
        TxnId::new(2, 0),
        &read(1, 9),
    )
    .expect("save");
    builder
        .calvin
        .applied
        .install(VSHARD, NOT_YET_APPLIED_EPOCH, BTreeSet::from([(2, 0)]));
    let vshards = BTreeSet::from([VSHARD]);
    let logs = capture_group(&builder, &vshards).expect("capture");
    assert_eq!(logs.len(), 1);
    assert_eq!((logs[0].epoch, logs[0].position), (3, 2));

    let (target, _target_dir) = state();
    let stale = TxnId::new(1, 0);
    save_event(target.credentials.catalog(), VSHARD, stale, &read(1, 1)).expect("save");
    target
        .calvin
        .read_results
        .vshard(VSHARD)
        .push(stale, read(1, 1), 8, false);
    install_group(&target, &vshards, logs).expect("install");

    let buffer = target.calvin.read_results.vshard(VSHARD);
    assert!(!buffer.waits(stale));
    assert!(!buffer.has_unsaved());
    assert!(buffer.take(open).expect("installed txn").stored);
    let mut expected = BarrierLog::default();
    expected.note(read(1, 10));
    assert_eq!(
        load_log(target.credentials.catalog(), VSHARD, open).expect("load"),
        expected
    );
    assert_eq!(
        load_log(target.credentials.catalog(), VSHARD, stale).expect("load"),
        BarrierLog::default()
    );
}

/// A leftover row of a finished txn goes on the sweep, with no restart.
/// The row of an unfinished txn stays.
#[test]
fn the_sweep_removes_a_finished_txns_leftover_row() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    let done = TxnId::new(8, 0);
    let open = TxnId::new(9, 0);
    save_event(catalog, VSHARD, done, &read(1, 1)).expect("save");
    save_event(catalog, VSHARD, open, &read(1, 2)).expect("save");
    save_event(catalog, VSHARD + 1, done, &read(1, 3)).expect("save");
    let ledger = state.calvin.applied.get_or_create(VSHARD);
    ledger.mark_terminal(done.epoch, done.position);

    assert_eq!(sweep_finished(catalog, VSHARD, &ledger).expect("sweep"), 1);

    let left: Vec<(u32, u64, u32)> = catalog
        .load_calvin_barrier_logs(None)
        .expect("load")
        .into_iter()
        .map(|row| (row.vshard_id, row.epoch, row.position))
        .collect();
    assert_eq!(left, vec![(VSHARD, 9, 0), (VSHARD + 1, 8, 0)]);
    assert_eq!(sweep_finished(catalog, VSHARD, &ledger).expect("sweep"), 0);
}

/// A vShard holding an unsaved event refuses the capture.
#[test]
fn an_unsaved_event_refuses_the_capture() {
    let (state, _dir) = state();
    state
        .calvin
        .read_results
        .vshard(VSHARD)
        .push(TxnId::new(1, 0), read(1, 1), 8, false);
    assert!(capture_group(&state, &BTreeSet::from([VSHARD])).is_err());
}
