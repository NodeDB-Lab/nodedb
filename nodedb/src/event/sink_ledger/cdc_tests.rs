use super::*;

#[test]
fn a_row_names_its_stream_and_rows_of_a_stream_stay_in_its_bounds() {
    let stream: BufferKey = (DatabaseId::new(3), 7, "orders_stream".into());
    let prefix = stream_prefix(&stream);
    let row = event_row(&prefix, 9, CdcOffset::new(42, 5));
    assert_eq!(row_stream(&row), Some(stream.clone()));
    let (first, last) = stream_bounds(&stream);
    assert!(first.as_slice() <= row.as_slice() && row.as_slice() <= last.as_slice());

    let other: BufferKey = (DatabaseId::new(3), 7, "orders_stream_2".into());
    let other_row = event_row(&stream_prefix(&other), 0, CdcOffset::new(1, 0));
    assert!(!(first.as_slice() <= other_row.as_slice() && other_row.as_slice() <= last.as_slice()));
}

#[test]
fn equal_positions_of_two_partitions_keep_two_rows() {
    let prefix = stream_prefix(&(DatabaseId::new(3), 7, "orders_stream".into()));
    let position = CdcOffset::new(55, 2);
    assert_ne!(
        event_row(&prefix, 1, position),
        event_row(&prefix, 2, position)
    );
}
#[test]
fn floors_persist_rise_only_and_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = CdcLedger::open(dir.path()).expect("open ledger");
    ledger
        .persist_floors(&[(3, CdcOffset::at(0, 90, 0))])
        .expect("persist");
    ledger
        .persist_floors(&[(3, CdcOffset::at(0, 40, 0)), (5, CdcOffset::at(1, 7, 0))])
        .expect("persist");
    drop(ledger);
    let ledger = CdcLedger::open(dir.path()).expect("reopen ledger");
    let router = CdcRouter::new(std::sync::Arc::new(crate::event::cdc::StreamRegistry::new()));
    ledger.restore_into(&router).expect("restore");
    assert_eq!(
        router.availability().floor(3),
        Some(CdcOffset::at(0, 90, 0))
    );
    assert_eq!(router.availability().floor(5), Some(CdcOffset::at(1, 7, 0)));
}
