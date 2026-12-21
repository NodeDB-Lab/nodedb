use super::*;

#[test]
fn keys_split_into_collection_and_storage_key() {
    let (db, collection, rest) = split_key("0:7:users:0000002a", 7).unwrap();
    assert_eq!((db, collection, rest), (0, "users", "0000002a"));
    assert!(split_key("0:8:users:0000002a", 7).is_err());
    assert!(split_key("0:7:users", 7).is_err());
}

#[test]
fn the_highest_row_surrogate_spans_every_row() {
    let highest = max_row_surrogate(
        7,
        &[
            ("0:7:plain:0000002a\x0000000000000000000100".into(), vec![]),
            ("0:7:ledger:000000ff\x0000000000000000000100".into(), vec![]),
        ],
    )
    .unwrap();
    assert_eq!(
        highest,
        StorageKey::parse("000000ff").unwrap().surrogate().as_u32()
    );
    assert_eq!(max_row_surrogate(7, &[]).unwrap(), 0);
    assert!(
        max_row_surrogate(
            7,
            &[("0:7:plain:zz\x0000000000000000000100".into(), vec![])]
        )
        .is_err()
    );
    assert!(
        max_row_surrogate(7, &[("0:7:plain:0000002a".into(), vec![])]).is_err(),
        "a key without a version stamp is malformed"
    );
}

#[test]
fn versions_group_under_their_row_in_system_time_order() {
    let grouped = group_rows(
        7,
        vec![
            (
                "0:7:ledger:00000002\x0000000000000000000200".into(),
                vec![2],
            ),
            (
                "0:7:ledger:00000002\x0000000000000000000100".into(),
                vec![1],
            ),
        ],
    )
    .unwrap();
    let ledger = &grouped[&(0, "ledger".to_string())];
    let key = StorageKey::parse("00000002").unwrap();
    let order: Vec<i64> = ledger[&key].iter().map(|(sys, _)| *sys).collect();
    assert_eq!(order, vec![100, 200]);
}
