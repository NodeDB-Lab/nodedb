use super::*;

fn action(row: &str) -> HeldAction {
    HeldAction {
        database_id: 0,
        tenant_id: 1,
        vshard_id: 2,
        collection: "orders".into(),
        op: 1,
        count: 1,
        row: Some(row.into()),
        source: crate::event::types::EventSource::User.wal_code(),
        new_value: None,
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        commit_hlc: None,
    }
}

fn at(index: u64, ordinal: u64) -> CdcOffset {
    CdcOffset::data_event(0, index, ordinal)
}

#[test]
fn held_events_come_back_in_position_order_above_the_cursor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = ActionLedger::open(dir.path()).expect("open");
    ledger.hold(2, at(9, 1), &action("c")).expect("hold");
    ledger.hold(2, at(7, 2), &action("b")).expect("hold");
    ledger.hold(2, at(7, 1), &action("a")).expect("hold");
    ledger.hold(5, at(1, 1), &action("x")).expect("hold");
    // A replayed event holds the same row again.
    ledger.hold(2, at(7, 1), &action("a")).expect("hold");

    assert_eq!(ledger.partitions().expect("partitions"), vec![2, 5]);
    assert_eq!(ledger.tail(2).expect("tail"), Some(at(9, 1)));
    assert_eq!(ledger.tail(3).expect("tail"), None);
    let rows = |after| -> Vec<String> {
        ledger
            .held_after(2, after, 10)
            .expect("read")
            .into_iter()
            .filter_map(|(_, held)| held.row)
            .collect()
    };
    assert_eq!(rows(CdcOffset::ZERO), vec!["a", "b", "c"]);
    assert_eq!(rows(at(7, 1)), vec!["b", "c"]);
}

#[test]
fn release_removes_only_the_partition_prefix_through_the_cursor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = ActionLedger::open(dir.path()).expect("open");
    ledger.hold(2, at(7, 1), &action("a")).expect("hold");
    ledger.hold(2, at(9, 1), &action("c")).expect("hold");
    ledger.hold(3, at(1, 1), &action("x")).expect("hold");

    ledger.release_through(2, at(7, 1)).expect("release");
    let left = ledger.held_after(2, CdcOffset::ZERO, 10).expect("read");
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1.row.as_deref(), Some("c"));

    drop(ledger);
    let reopened = ActionLedger::open(dir.path()).expect("reopen");
    assert_eq!(reopened.partitions().expect("partitions"), vec![2, 3]);
}

#[test]
fn a_snapshot_replaces_the_rows_through_its_cut_and_keeps_later_ones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = ActionLedger::open(dir.path()).expect("open");
    ledger.hold(2, at(3, 1), &action("stale")).expect("hold");
    ledger.hold(2, at(20, 1), &action("later")).expect("hold");
    let carried = vec![(at(5, 1), action("carried").to_bytes().expect("encode"))];
    ledger
        .replace_through(2, Some(CdcOffset::whole_write(0, 10)), &carried)
        .expect("replace");
    let rows: Vec<String> = ledger
        .held_after(2, CdcOffset::ZERO, 10)
        .expect("read")
        .into_iter()
        .filter_map(|(_, held)| held.row)
        .collect();
    assert_eq!(rows, vec!["carried", "later"]);
    assert_eq!(ledger.rows_of(2).expect("rows").len(), 2);
    // A row that does not decode is refused.
    assert!(
        ledger
            .replace_through(2, None, &[(at(30, 1), vec![0xc1])])
            .is_err()
    );
}
