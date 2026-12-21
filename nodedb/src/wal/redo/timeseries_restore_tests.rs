use super::*;

#[test]
fn restored_rows_round_trip() {
    let redo = TimeseriesRestoreRedo {
        collection: "cpu".into(),
        rows: vec![1, 2, 3],
    };
    let bytes = redo.encode().expect("encode");
    assert_eq!(TimeseriesRestoreRedo::decode(&bytes), Some(redo));
    assert!(crate::wal::ColumnarRestoreRedo::decode(&bytes).is_none());
}
