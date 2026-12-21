use super::*;

fn key(db: u64, name: &str) -> FenceKey {
    FenceKey::Collection {
        db: DatabaseId::new(db),
        name: name.into(),
    }
}

fn write(keys: Vec<FenceKey>, vshard: u32) -> Footprint {
    Footprint::Write {
        keys,
        vshard: VShardId::new(vshard),
    }
}

fn whole(db: u64, vshard: u32) -> Footprint {
    Footprint::WholeDatabase {
        db: DatabaseId::new(db),
        vshard: VShardId::new(vshard),
    }
}

#[test]
fn two_writes_of_one_vshard_union_their_keys() {
    let joined = write(vec![key(0, "a")], 1).join(write(vec![key(0, "b")], 1));
    assert_eq!(joined, write(vec![key(0, "a"), key(0, "b")], 1));
    assert_eq!(
        write(Vec::new(), 1).join(write(Vec::new(), 2)),
        Footprint::Core
    );
}

#[test]
fn a_read_joins_a_write_as_a_write() {
    let joined = Footprint::Keys(vec![key(0, "a")]).join(write(vec![key(0, "b")], 1));
    assert_eq!(joined, write(vec![key(0, "a"), key(0, "b")], 1));
}

#[test]
fn a_whole_database_absorbs_only_keys_of_its_database() {
    assert_eq!(
        Footprint::Keys(vec![key(0, "a")]).join(whole(0, 1)),
        whole(0, 1)
    );
    assert_eq!(
        Footprint::Keys(vec![key(7, "a")]).join(whole(0, 1)),
        Footprint::Core
    );
    assert_eq!(write(vec![key(0, "a")], 1).join(whole(0, 1)), whole(0, 1));
    assert_eq!(whole(0, 1).join(whole(7, 1)), Footprint::Core);
    assert_eq!(whole(0, 1).join(whole(0, 1)), whole(0, 1));
}

#[test]
fn a_task_of_a_transaction_keys_its_overlay() {
    let overlay = FenceKey::TxnOverlay(TxnId::new(9));
    let txn = Some(TxnId::new(9));
    assert_eq!(
        Footprint::Keys(vec![key(0, "a")]).in_txn(txn),
        Footprint::Keys(vec![key(0, "a"), overlay.clone()])
    );
    assert_eq!(
        write(vec![key(0, "a")], 1).in_txn(txn),
        write(vec![key(0, "a"), overlay], 1)
    );
    // An overlay spans databases: no whole database covers it.
    assert_eq!(whole(0, 1).in_txn(txn), Footprint::Core);
    assert_eq!(
        Footprint::Keys(Vec::new()).in_txn(txn),
        Footprint::Keys(Vec::new())
    );
    assert_eq!(Footprint::Background.in_txn(txn), Footprint::Background);
    assert_eq!(whole(0, 1).in_txn(None), whole(0, 1));
}

/// A marker's install absorbs keys and joins any other write as `Core`.
#[test]
fn a_marker_install_absorbs_keys_alone() {
    let parked = |keys: Vec<FenceKey>| Footprint::WriteAfterPark {
        keys,
        vshard: VShardId::new(1),
    };
    assert_eq!(
        parked(vec![key(0, "a")]).join(Footprint::Keys(vec![key(0, "b")])),
        parked(vec![key(0, "a"), key(0, "b")])
    );
    assert_eq!(
        parked(vec![key(0, "a")]).join(write(vec![key(0, "b")], 1)),
        Footprint::Core
    );
    assert_eq!(parked(Vec::new()).join(whole(0, 1)), Footprint::Core);
}

#[test]
fn core_and_background_join_to_core() {
    assert_eq!(
        Footprint::Background.join(Footprint::Keys(Vec::new())),
        Footprint::Core
    );
    assert_eq!(whole(0, 1).join(Footprint::Core), Footprint::Core);
}
