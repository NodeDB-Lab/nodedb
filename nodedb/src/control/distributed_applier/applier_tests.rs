use super::*;

fn entry(index: u64, data: &[u8]) -> LogEntry {
    LogEntry {
        term: 1,
        index,
        data: data.to_vec(),
    }
}

#[test]
fn redelivered_batch_is_not_queued_twice() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let entries = vec![entry(1, b"a"), entry(2, b"b")];

    assert_eq!(applier.apply_committed(7, &entries), 2);
    let batch = rx.try_recv().expect("first delivery queued");
    assert_eq!(batch.entries.len(), 2);

    // Raft re-collects from `last_applied + 1` while the batch is still in
    // flight, so the identical prefix arrives again.
    assert_eq!(applier.apply_committed(7, &entries), 2);
    assert!(
        rx.try_recv().is_err(),
        "re-delivered entries must not reach the apply loop a second time"
    );
}

#[test]
fn new_index_after_a_redelivered_prefix_still_applies() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let entries = vec![entry(1, b"a"), entry(2, b"b"), entry(3, b"c")];

    applier.apply_committed(7, &entries[..2]);
    rx.try_recv().expect("first delivery queued");

    assert_eq!(applier.apply_committed(7, &entries), 3);
    let batch = rx.try_recv().expect("the new entry must be queued");
    let indexes: Vec<u64> = batch.entries.iter().map(|e| e.index).collect();
    assert_eq!(indexes, vec![3]);
}

#[test]
fn watermark_is_per_group() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let entries = vec![entry(1, b"a")];

    applier.apply_committed(7, &entries);
    rx.try_recv().expect("group 7 queued");

    // Index 1 of a different group is a different entry entirely.
    applier.apply_committed(8, &entries);
    let batch = rx.try_recv().expect("group 8 queued");
    assert_eq!(batch.group_id, 8);
}

#[test]
fn a_leader_change_noop_is_handed_off_once() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let noop = vec![entry(1, b"")];

    applier.apply_committed(7, &noop);
    let batch = rx.try_recv().expect("the no-op reaches the apply loop");
    assert!(batch.entries[0].data.is_empty());

    applier.apply_committed(7, &noop);
    assert!(
        rx.try_recv().is_err(),
        "a second hand-off would resolve the no-op's waiter twice"
    );
}

#[test]
fn queue_full_keeps_the_rejected_entries_replayable() {
    let (tx, mut rx) = mpsc::channel(1);
    let applier = DistributedApplier::new(tx, Arc::new(ProposeTracker::new()));

    applier.apply_committed(7, &[entry(1, b"a")]);
    assert_eq!(
        applier.apply_committed(7, &[entry(2, b"b")]),
        0,
        "a full queue must not advance raft's applied index"
    );

    rx.try_recv().expect("first batch queued");
    assert_eq!(applier.apply_committed(7, &[entry(2, b"b")]), 2);
    let batch = rx
        .try_recv()
        .expect("the rejected entry must be re-accepted");
    assert_eq!(batch.entries[0].index, 2);
}

#[test]
fn a_rejected_batch_is_handed_off_whole_with_its_noops_on_retry() {
    let (tx, mut rx) = mpsc::channel(1);
    let applier = DistributedApplier::new(tx, Arc::new(ProposeTracker::new()));
    let entries = vec![entry(2, b""), entry(3, b"x")];

    applier.apply_committed(7, &[entry(1, b"a")]);
    assert_eq!(applier.apply_committed(7, &entries), 0);

    rx.try_recv().expect("first batch queued");
    assert_eq!(applier.apply_committed(7, &entries), 3);
    let batch = rx
        .try_recv()
        .expect("the rejected entries must be re-accepted");
    let indexes: Vec<u64> = batch.entries.iter().map(|e| e.index).collect();
    assert_eq!(indexes, vec![2, 3]);
}

/// A group past its apply window waits for Raft to deliver it again. A
/// different group still hands its entries off.
#[test]
fn a_group_past_its_window_waits_while_another_group_hands_off() {
    let tracker = Arc::new(ProposeTracker::new());
    let (applier, mut rx) = create_distributed_applier(Arc::clone(&tracker));
    let limit = crate::control::distributed_applier::APPLY_WINDOW_PER_GROUP as u64;
    let full: Vec<LogEntry> = (1..=limit).map(|i| entry(i, b"w")).collect();

    assert_eq!(applier.apply_committed(7, &full), limit);
    rx.try_recv().expect("group 7 fills its window");
    assert_eq!(
        applier.apply_committed(7, &[entry(limit + 1, b"w")]),
        0,
        "a full window must not advance raft's applied index"
    );
    assert_eq!(applier.apply_committed(8, &[entry(1, b"w")]), 1);
    assert_eq!(rx.try_recv().expect("group 8 hands off").group_id, 8);

    tracker.window().release(7, 1);
    assert_eq!(
        applier.apply_committed(7, &[entry(limit + 1, b"w")]),
        limit + 1
    );
    let batch = rx
        .try_recv()
        .expect("group 7 hands off once a slot settles");
    assert_eq!(batch.entries[0].index, limit + 1);
}

/// Two concurrent deliveries of one group must not both claim the same
/// entries. Handing a batch off twice applies every append-shaped write in
/// it twice, which a PK-less engine records as duplicate rows.
#[test]
fn concurrent_deliveries_claim_disjoint_entries() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let applier = Arc::new(applier);
    let entries = vec![entry(1, b"a"), entry(2, b"b"), entry(3, b"c")];

    let threads: Vec<_> = (0..8)
        .map(|_| {
            let applier = Arc::clone(&applier);
            let entries = entries.clone();
            std::thread::spawn(move || applier.apply_committed(4, &entries))
        })
        .collect();
    for t in threads {
        t.join().expect("delivery thread");
    }

    let mut claimed: Vec<u64> = Vec::new();
    while let Ok(batch) = rx.try_recv() {
        claimed.extend(batch.entries.iter().map(|e| e.index));
    }
    claimed.sort_unstable();
    assert_eq!(
        claimed,
        vec![1, 2, 3],
        "each committed index must be handed off exactly once"
    );
}

/// A batch that repeats a committed index must hand that entry off once.
/// The second copy would apply the same write again, which an append-shaped
/// engine records as a duplicate row.
#[test]
fn a_repeated_index_in_one_batch_is_handed_off_once() {
    let (applier, mut rx) = create_distributed_applier(Arc::new(ProposeTracker::new()));
    let entries = vec![
        entry(6, b"a"),
        entry(7, b"b"),
        entry(7, b"b"),
        entry(8, b"c"),
    ];

    assert_eq!(applier.apply_committed(4, &entries), 8);

    let batch = rx.try_recv().expect("batch queued");
    let indices: Vec<u64> = batch.entries.iter().map(|e| e.index).collect();
    assert_eq!(
        indices,
        vec![6, 7, 8],
        "the repeated index must appear once in the handed-off batch"
    );
}
