use super::*;

fn make_request(lsn: u64) -> CrossShardWriteRequest {
    CrossShardWriteRequest {
        sql: "INSERT INTO audit VALUES (1)".into(),
        tenant_id: 1,
        database_id: 0,
        source_vshard: 3,
        source_lsn: lsn,
        source_sequence: lsn,
        origin: String::new(),
        cascade_depth: 0,
        source_collection: "orders".into(),
        target_vshard: 7,
    }
}

#[test]
fn enqueue_and_drain() {
    let metrics = Arc::new(CrossShardMetrics::new());
    let dispatcher = CrossShardDispatcher::new(1, Arc::clone(&metrics));

    assert!(dispatcher.enqueue(2, make_request(100)));
    assert!(dispatcher.enqueue(2, make_request(200)));
    assert!(dispatcher.enqueue(3, make_request(300)));

    let batch = dispatcher.drain_batch(2, 10);
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].request.source_lsn, 100);
    assert_eq!(batch[1].request.source_lsn, 200);

    let batch = dispatcher.drain_batch(3, 10);
    assert_eq!(batch.len(), 1);

    assert_eq!(
        metrics
            .writes_sent
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
}

#[test]
fn active_targets() {
    let metrics = Arc::new(CrossShardMetrics::new());
    let dispatcher = CrossShardDispatcher::new(1, Arc::clone(&metrics));

    dispatcher.enqueue(2, make_request(100));
    dispatcher.enqueue(3, make_request(200));

    let mut targets = dispatcher.active_targets();
    targets.sort();
    assert_eq!(targets, vec![2, 3]);
}

#[test]
fn fifo_ordering() {
    let metrics = Arc::new(CrossShardMetrics::new());
    let dispatcher = CrossShardDispatcher::new(1, Arc::clone(&metrics));

    for lsn in [300, 100, 200] {
        dispatcher.enqueue(2, make_request(lsn));
    }

    let batch = dispatcher.drain_batch(2, 10);
    let lsns: Vec<u64> = batch.iter().map(|w| w.request.source_lsn).collect();
    assert_eq!(lsns, vec![300, 100, 200]); // FIFO, not sorted.
}

#[test]
fn drain_batch_limit() {
    let metrics = Arc::new(CrossShardMetrics::new());
    let dispatcher = CrossShardDispatcher::new(1, Arc::clone(&metrics));

    for lsn in 1..=10 {
        dispatcher.enqueue(2, make_request(lsn * 100));
    }

    let batch = dispatcher.drain_batch(2, 3);
    assert_eq!(batch.len(), 3);
    // Remaining in queue.
    let remaining = dispatcher.drain_batch(2, 100);
    assert_eq!(remaining.len(), 7);
}
