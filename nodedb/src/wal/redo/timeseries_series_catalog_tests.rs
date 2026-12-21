use super::*;

#[test]
fn a_series_catalog_round_trips() {
    let redo = TimeseriesSeriesCatalogRedo {
        collection: "cpu".into(),
        catalog: vec![1, 2],
    };
    let bytes = redo.encode().expect("encode");
    assert_eq!(TimeseriesSeriesCatalogRedo::decode(&bytes), Some(redo));
    assert!(crate::wal::TimeseriesRestoreRedo::decode(&bytes).is_none());
}
