use super::*;
use crate::event::topic::committed::event::tests::publish;

fn origin(partition: u32, index: u64, ordinal: u64) -> PublishOrigin {
    PublishOrigin {
        partition,
        position: CdcOffset::data_event(0, index, ordinal),
    }
}

#[test]
fn held_messages_come_back_in_position_order_above_the_cursor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = PublishLedger::open(dir.path()).expect("open");
    ledger
        .hold(&origin(2, 9, 1), &publish("feed", "c"))
        .expect("hold");
    ledger
        .hold(&origin(2, 7, 2), &publish("feed", "b"))
        .expect("hold");
    ledger
        .hold(&origin(2, 7, 1), &publish("feed", "a"))
        .expect("hold");
    ledger
        .hold(&origin(5, 1, 1), &publish("other", "x"))
        .expect("hold");
    // A replayed event holds the same message again.
    ledger
        .hold(&origin(2, 7, 1), &publish("feed", "a"))
        .expect("hold");

    assert_eq!(ledger.partitions().expect("partitions"), vec![2, 5]);
    let payloads = |after| -> Vec<String> {
        ledger
            .held_after(2, after, 10)
            .expect("read")
            .into_iter()
            .map(|(_, publish)| publish.payload)
            .collect()
    };
    assert_eq!(payloads(CdcOffset::ZERO), vec!["a", "b", "c"]);
    assert_eq!(payloads(origin(2, 7, 1).position), vec!["b", "c"]);
    assert_eq!(
        ledger
            .held_after(2, CdcOffset::ZERO, 1)
            .expect("read")
            .len(),
        1
    );
}

#[test]
fn release_removes_only_the_partition_prefix_through_the_cursor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ledger = PublishLedger::open(dir.path()).expect("open");
    ledger
        .hold(&origin(2, 7, 1), &publish("feed", "a"))
        .expect("hold");
    ledger
        .hold(&origin(2, 9, 1), &publish("feed", "c"))
        .expect("hold");
    ledger
        .hold(&origin(3, 1, 1), &publish("feed", "x"))
        .expect("hold");

    ledger
        .release_through(2, origin(2, 7, 1).position)
        .expect("release");
    let left = ledger.held_after(2, CdcOffset::ZERO, 10).expect("read");
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1.payload, "c");
    assert_eq!(ledger.partitions().expect("partitions"), vec![2, 3]);

    // The ledger survives a reopen.
    drop(ledger);
    let reopened = PublishLedger::open(dir.path()).expect("reopen");
    assert_eq!(reopened.partitions().expect("partitions"), vec![2, 3]);
}
