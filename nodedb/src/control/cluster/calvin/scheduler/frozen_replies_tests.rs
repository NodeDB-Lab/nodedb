use super::*;
use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;

fn reply(epoch: u64) -> CalvinFrozenReply {
    CalvinFrozenReply {
        epoch,
        position: 0,
        vshard: 5,
        plans: Vec::new(),
    }
}

#[test]
fn a_stored_reply_reloads_and_a_finished_one_is_swept() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    assert!(store(&catalog, &reply(3)).expect("store"));
    assert!(store(&catalog, &reply(4)).expect("store"));
    assert_eq!(
        load(&catalog, 5, TxnId::new(3, 0)).expect("load"),
        Some(reply(3))
    );
    assert!(holds(&catalog, 5, TxnId::new(4, 0)).expect("holds"));
    let ledger = CalvinAppliedLedger::new(NOT_YET_APPLIED_EPOCH, BTreeSet::new());
    ledger.mark_terminal(3, 0);
    assert_eq!(sweep_finished(&catalog, 5, &ledger).expect("sweep"), 1);
    assert!(!holds(&catalog, 5, TxnId::new(3, 0)).expect("holds"));
    assert!(holds(&catalog, 5, TxnId::new(4, 0)).expect("holds"));
    remove(&catalog, 5, TxnId::new(4, 0)).expect("remove");
    assert!(!holds(&catalog, 5, TxnId::new(4, 0)).expect("holds"));
}

fn state() -> (std::sync::Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    (
        SharedState::new(dispatcher, wal).expect("shared state"),
        dir,
    )
}

fn at(vshard: u32, epoch: u64) -> CalvinFrozenReply {
    CalvinFrozenReply {
        epoch,
        position: 0,
        vshard,
        plans: Vec::new(),
    }
}

/// Boot removes the rows of finished txns before anything reads them,
/// and names every vShard whose rows wait.
#[test]
fn boot_removes_finished_rows_and_names_the_waiting_vshards() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    for reply in [at(5, 3), at(5, 4), at(6, 2)] {
        store(catalog, &reply).expect("store");
    }
    state.calvin.applied.install(5, 3, BTreeSet::new());
    state.calvin.applied.install(6, 2, BTreeSet::new());

    let waiting = restore_at_boot(&state).expect("restore");

    assert_eq!(waiting, BTreeSet::from([5]));
    assert!(!holds(catalog, 5, TxnId::new(3, 0)).expect("holds"));
    assert!(holds(catalog, 5, TxnId::new(4, 0)).expect("holds"));
    assert!(!holds(catalog, 6, TxnId::new(2, 0)).expect("holds"));
    assert_eq!(
        stored_vshards(catalog).expect("vshards"),
        BTreeSet::from([5])
    );
}

/// A snapshot install keeps no row of a txn this node finished, and
/// replaces the rest of the group's rows.
#[test]
fn a_snapshot_install_drops_rows_of_finished_txns() {
    let (state, _dir) = state();
    let catalog = state.credentials.catalog();
    store(catalog, &at(5, 1)).expect("store");
    state.calvin.applied.install(5, 3, BTreeSet::new());
    let cut = |epoch: u64| CutFrozenReply {
        vshard_id: 5,
        epoch,
        position: 0,
        reply: at(5, epoch).to_bytes().expect("encode"),
    };

    install_group(&state, &BTreeSet::from([5]), vec![cut(2), cut(4)]).expect("install");

    assert!(!holds(catalog, 5, TxnId::new(1, 0)).expect("holds"));
    assert!(!holds(catalog, 5, TxnId::new(2, 0)).expect("holds"));
    assert!(holds(catalog, 5, TxnId::new(4, 0)).expect("holds"));
}
