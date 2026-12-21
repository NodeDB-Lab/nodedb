use nodedb_physical::physical_plan::meta::PassiveReadKeyId;
use nodedb_types::{QualifiedCollection, Value};

use super::*;

fn read(passive_vshard: u32) -> BarrierEvent {
    BarrierEvent::Read {
        passive_vshard,
        values: vec![(
            PassiveReadKeyId::surrogate(
                QualifiedCollection::from_stored(nodedb_types::DatabaseId::DEFAULT, "c".to_owned())
                    .expect("bare name"),
                1,
            ),
            Value::Null,
        )],
    }
}

/// Events of one txn fold into one log, in push order.
#[test]
fn events_of_a_txn_fold_in_push_order() {
    let buffer = VShardReadResults::new(4);
    let txn = TxnId::new(3, 1);
    buffer.push(txn, read(1), 8, true);
    buffer.push(txn, BarrierEvent::Timeout, 8, true);
    buffer.push(txn, read(2), 8, true);
    assert_eq!(buffer.waiting_txns(), 1);
    let events = buffer.take(txn).expect("buffered log");
    assert!(!events.stored);
    assert_eq!(
        events.memory.missing(&[1, 2].into_iter().collect()),
        vec![2]
    );
    assert_eq!(buffer.waiting_txns(), 0);
}

/// A saved event past the bound moves its txn to its row, and every
/// later saved event of it stays in the row alone.
#[test]
fn a_saved_event_past_the_bound_moves_its_txn_to_its_row() {
    let buffer = VShardReadResults::new(4);
    let first = TxnId::new(1, 0);
    let second = TxnId::new(1, 1);
    buffer.push(first, read(1), 1, true);
    buffer.push(second, read(1), 1, true);
    buffer.push(second, BarrierEvent::Timeout, 1, true);
    assert_eq!(buffer.waiting_txns(), 2);
    // A duplicate of a held event takes no room and moves nothing.
    buffer.push(first, read(1), 1, true);
    let first_events = buffer.take(first).expect("first txn");
    assert!(!first_events.stored);
    assert_eq!(first_events.memory.event_count(), 1);
    let second_events = buffer.take(second).expect("second txn");
    assert_eq!(
        second_events,
        BufferedEvents {
            memory: BarrierLog::default(),
            stored: true,
        }
    );
}

/// An unsaved event stays in memory past the bound, and every later
/// event of its txn stays in memory too.
#[test]
fn an_unsaved_event_stays_in_memory_with_every_later_one() {
    let buffer = VShardReadResults::new(4);
    let full = TxnId::new(1, 0);
    let txn = TxnId::new(2, 0);
    buffer.push(full, read(1), 1, true);
    buffer.push(txn, read(1), 1, false);
    assert!(buffer.is_unsaved(txn));
    assert!(buffer.has_unsaved());
    buffer.push(txn, BarrierEvent::Timeout, 1, true);
    let events = buffer.take(txn).expect("unsaved txn");
    assert!(!events.stored);
    assert_eq!(events.memory.event_count(), 2);
    assert!(buffer.is_unsaved(txn), "the row still lacks the event");
    assert!(buffer.forget_txn(txn));
    assert!(!buffer.has_unsaved());
}

/// Only the txns the scheduler holds leave the buffer, stored ones too.
#[test]
fn take_held_takes_only_held_txns() {
    let buffer = VShardReadResults::new(4);
    buffer.push(TxnId::new(1, 0), read(1), 8, true);
    buffer.push(TxnId::new(2, 0), read(1), 8, true);
    buffer.mark_stored([TxnId::new(3, 0)]);
    let taken = buffer.take_held(|txn| txn.epoch >= 2);
    let txns: Vec<TxnId> = taken.iter().map(|(txn, _)| *txn).collect();
    assert_eq!(txns, vec![TxnId::new(2, 0), TxnId::new(3, 0)]);
    assert!(taken[1].1.stored);
    assert_eq!(buffer.waiting_txns(), 1);
}

/// Events a stopping scheduler hands back come before the ones buffered
/// since, and a finished txn's events leave the buffer.
#[test]
fn restore_keeps_log_order_and_discard_drops_finished() {
    let buffer = VShardReadResults::new(4);
    let txn = TxnId::new(5, 0);
    buffer.push(txn, BarrierEvent::Timeout, 8, true);
    let mut earlier = BarrierLog::default();
    earlier.note(read(1));
    buffer.restore(
        txn,
        BufferedEvents {
            memory: earlier,
            stored: true,
        },
    );
    let events = buffer.take(txn).expect("restored log");
    assert!(events.stored);
    assert!(events.memory.missing(&[1].into_iter().collect()).is_empty());

    buffer.push(TxnId::new(6, 0), read(1), 8, false);
    buffer.mark_stored([TxnId::new(7, 0)]);
    buffer.discard_finished(|txn| txn.epoch >= 6);
    assert_eq!(buffer.waiting_txns(), 0);
    assert!(!buffer.has_unsaved());
}

/// A snapshot install replaces every waiting event with its rows.
#[test]
fn a_reset_keeps_only_the_installed_rows() {
    let buffer = VShardReadResults::new(4);
    buffer.push(TxnId::new(1, 0), read(1), 8, false);
    buffer.reset_to_stored(BTreeSet::from([TxnId::new(2, 0)]));
    assert!(!buffer.has_unsaved());
    assert!(!buffer.waits(TxnId::new(1, 0)));
    assert!(buffer.waits(TxnId::new(2, 0)));
}

/// The buffer names the latest applied read-result entries, oldest
/// first, and drops the oldest past the history bound.
#[test]
fn applied_read_entries_keep_the_latest() {
    let buffer = VShardReadResults::new(4);
    for index in 0..(READ_ENTRY_HISTORY as u64 + 2) {
        buffer.note_read_applied(3, index);
    }
    let entries = buffer.read_entries();
    assert_eq!(entries.len(), READ_ENTRY_HISTORY);
    assert_eq!(entries.first(), Some(&(3, 2)));
    assert_eq!(buffer.reads_applied(), READ_ENTRY_HISTORY as u64 + 2);
}

/// A push wakes a waiting scheduler.
#[tokio::test]
async fn a_push_wakes_the_scheduler() {
    let buffer = Arc::new(VShardReadResults::new(4));
    let waiter = {
        let buffer = Arc::clone(&buffer);
        tokio::spawn(async move { buffer.pushed().await })
    };
    buffer.push(TxnId::new(1, 0), read(1), 8, true);
    tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .expect("the push wakes the waiter")
        .expect("waiter task");
}
