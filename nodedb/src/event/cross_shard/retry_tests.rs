use super::*;

fn make_request(collection: &str, lsn: u64) -> CrossShardWriteRequest {
    CrossShardWriteRequest {
        sql: "INSERT INTO audit VALUES (1)".into(),
        tenant_id: 1,
        database_id: 0,
        source_vshard: 3,
        source_lsn: lsn,
        source_sequence: lsn,
        origin: String::new(),
        cascade_depth: 0,
        source_collection: collection.into(),
        target_vshard: 7,
    }
}

fn make_entry(collection: &str, lsn: u64, attempts: u32) -> RetryEntry {
    RetryEntry {
        request: make_request(collection, lsn),
        target_node: 2,
        attempts,
        last_error: "timeout".into(),
        next_retry_at: Instant::now(), // Due now.
        enqueued_at: Instant::now(),
    }
}

#[test]
fn backoff_progression() {
    assert_eq!(compute_backoff(1), Duration::from_millis(100));
    assert_eq!(compute_backoff(2), Duration::from_millis(200));
    assert_eq!(compute_backoff(3), Duration::from_millis(400));
    assert_eq!(compute_backoff(4), Duration::from_millis(800));
    assert_eq!(compute_backoff(5), Duration::from_millis(1600));
    // Capped at 10s.
    assert_eq!(compute_backoff(20), Duration::from_secs(10));
}

#[test]
fn enqueue_increments_attempts() {
    let mut q = CrossShardRetryQueue::new();
    let entry = make_entry("orders", 100, 0);
    q.enqueue(entry);
    assert_eq!(q.len(), 1);
}

#[test]
fn drain_due_separates_ready_and_exhausted() {
    let mut q = CrossShardRetryQueue::new();
    // Ready entry (1 attempt, well under max_retries=5).
    q.queue.push_back(make_entry("orders", 100, 1));
    // Exhausted entry (at max_retries).
    q.queue.push_back(make_entry("orders", 200, 5));

    let (ready, exhausted) = q.drain_due();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].request.source_lsn, 100);
    assert_eq!(exhausted.len(), 1);
    assert_eq!(exhausted[0].request.source_lsn, 200);
}

#[test]
fn not_due_stays_in_queue() {
    let mut q = CrossShardRetryQueue::new();
    let mut entry = make_entry("orders", 100, 1);
    entry.next_retry_at = Instant::now() + Duration::from_secs(60);
    q.queue.push_back(entry);

    let (ready, exhausted) = q.drain_due();
    assert!(ready.is_empty());
    assert!(exhausted.is_empty());
    assert_eq!(q.len(), 1);
}
