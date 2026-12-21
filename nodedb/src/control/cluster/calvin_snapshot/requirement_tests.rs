use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::cluster::calvin::scheduler::NOT_YET_APPLIED_EPOCH;
use crate::control::security::catalog::calvin_applied::StoredCalvinApplied;
use crate::wal::WalManager;

#[test]
fn forget_left_retains_mirror_ledgers_on_catalog_error_and_resets_on_retry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("forget-left.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let catalog = state.credentials.catalog();

    state.calvin.applied.install(5, 4, BTreeSet::new());
    state
        .calvin
        .applied
        .install_mirror(100, 5, 9, BTreeSet::from([(10, 1)]));
    catalog
        .save_calvin_applied(state.calvin.applied.snapshot_all())
        .expect("persist initial ledgers");

    FAIL_NEXT_CALVIN_APPLIED_REPLACE.with(|flag| flag.set(true));
    assert!(forget_left(&state, &[5]).is_err());

    assert_eq!(state.calvin.applied.mirrors_on(5), vec![100]);
    assert!(state.calvin.applied.get(5).is_some());
    let saved_after_err = catalog.load_all_calvin_applied().expect("load after err");
    assert!(saved_after_err.contains(&StoredCalvinApplied {
        mirror_database: Some(100),
        vshard_id: 5,
        fully_applied_epoch: 9,
        tail: BTreeSet::from([(10, 1)]),
    }));

    forget_left(&state, &[5]).expect("retry succeeds");
    assert!(state.calvin.applied.mirrors_on(5).is_empty());
    assert!(state.calvin.applied.get(5).is_none());

    let saved_after_retry = catalog.load_all_calvin_applied().expect("load after retry");
    assert_eq!(
        saved_after_retry,
        vec![
            StoredCalvinApplied {
                mirror_database: None,
                vshard_id: 5,
                fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
                tail: BTreeSet::new(),
            },
            StoredCalvinApplied {
                mirror_database: Some(100),
                vshard_id: 5,
                fully_applied_epoch: NOT_YET_APPLIED_EPOCH,
                tail: BTreeSet::new(),
            },
        ]
    );
}

#[test]
fn forget_left_retries_after_the_bases_step_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("forget-bases.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let catalog = state.credentials.catalog();

    state.calvin.applied.install(5, 4, BTreeSet::new());
    state
        .calvin
        .applied
        .install_mirror(100, 5, 9, BTreeSet::from([(10, 1)]));
    catalog
        .save_calvin_applied(state.calvin.applied.snapshot_all())
        .expect("persist initial ledgers");
    state
        .calvin
        .bases
        .record_kept(catalog, &[(5, 41)])
        .expect("keep a base");
    assert!(CalvinBase::is_kept(state.calvin.bases.base(5)));

    FAIL_NEXT_CALVIN_BASES_FORGET.with(|flag| flag.set(true));
    assert!(forget_left(&state, &[5]).is_err());
    assert!(
        CalvinBase::is_kept(state.calvin.bases.base(5)),
        "a failed forget keeps the base for the retry"
    );

    forget_left(&state, &[5]).expect("retry succeeds");
    assert!(!CalvinBase::is_kept(state.calvin.bases.base(5)));
    assert!(state.calvin.applied.get(5).is_none());
    assert!(state.calvin.applied.mirrors_on(5).is_empty());
    let saved = catalog.load_all_calvin_applied().expect("load after retry");
    assert!(
        saved
            .iter()
            .filter(|row| row.vshard_id == 5)
            .all(|row| row.fully_applied_epoch == NOT_YET_APPLIED_EPOCH && row.tail.is_empty()),
        "every ledger row of the vShard is reset: {saved:?}"
    );
    assert_eq!(saved.iter().filter(|row| row.vshard_id == 5).count(), 2);
}
