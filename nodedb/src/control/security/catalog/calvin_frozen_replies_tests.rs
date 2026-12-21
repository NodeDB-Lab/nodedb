use super::*;

#[test]
fn the_first_stored_copy_stays() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    assert!(
        catalog
            .store_calvin_frozen_reply(3, 7, 1, b"first")
            .expect("store")
    );
    assert!(
        !catalog
            .store_calvin_frozen_reply(3, 7, 1, b"second")
            .expect("store")
    );
    assert_eq!(
        catalog.load_calvin_frozen_reply(3, 7, 1).expect("load"),
        Some(b"first".to_vec())
    );
    assert_eq!(
        catalog.load_calvin_frozen_reply(3, 7, 2).expect("load"),
        None
    );
}

#[test]
fn rows_load_by_vshard_and_go_on_remove_and_replace() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    for (vshard, epoch) in [(3, 1), (3, 2), (4, 1)] {
        catalog
            .store_calvin_frozen_reply(vshard, epoch, 0, b"r")
            .expect("store");
    }
    let three = catalog
        .load_calvin_frozen_replies(&BTreeSet::from([3]))
        .expect("load");
    assert_eq!(
        three.iter().map(|row| row.epoch).collect::<Vec<_>>(),
        vec![1, 2]
    );
    catalog
        .remove_calvin_frozen_replies(&[(3, 1, 0)])
        .expect("remove");
    assert_eq!(
        catalog.load_calvin_frozen_reply(3, 1, 0).expect("load"),
        None
    );
    catalog
        .replace_calvin_frozen_replies(
            &BTreeSet::from([3]),
            &[StoredFrozenReply {
                vshard_id: 3,
                epoch: 9,
                position: 0,
                reply: b"x".to_vec(),
            }],
        )
        .expect("replace");
    let three = catalog
        .load_calvin_frozen_replies(&BTreeSet::from([3]))
        .expect("load");
    assert_eq!(
        three.iter().map(|row| row.epoch).collect::<Vec<_>>(),
        vec![9]
    );
    assert!(
        catalog
            .load_calvin_frozen_reply(4, 1, 0)
            .expect("load")
            .is_some(),
        "another vShard's rows stay"
    );
}

#[test]
fn every_key_lists_in_key_order() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    for (vshard, epoch) in [(4, 1), (3, 2), (3, 1)] {
        catalog
            .store_calvin_frozen_reply(vshard, epoch, 0, b"r")
            .expect("store");
    }
    assert_eq!(
        catalog.all_calvin_frozen_reply_keys().expect("keys"),
        vec![(3, 1, 0), (3, 2, 0), (4, 1, 0)]
    );
}
