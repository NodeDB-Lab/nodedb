use super::*;

fn sample() -> ColumnarRestoreRedo {
    ColumnarRestoreRedo {
        collection: "metrics".into(),
        schema_bytes: vec![1, 2],
        surrogate: 9,
        versions: vec![
            ColumnarRestoreVersion {
                row: vec![3],
                sys_from: 10,
                sys_to: Some(20),
            },
            ColumnarRestoreVersion {
                row: vec![4],
                sys_from: 20,
                sys_to: None,
            },
        ],
    }
}

#[test]
fn a_restored_key_round_trips() {
    let bytes = sample().encode().expect("encode");
    assert_eq!(ColumnarRestoreRedo::decode(&bytes), Some(sample()));
}

#[test]
fn another_pair_is_no_restored_key() {
    let other = zerompk::to_msgpack_vec(&("kv_restore", sample())).expect("encode");
    assert!(ColumnarRestoreRedo::decode(&other).is_none());
}
