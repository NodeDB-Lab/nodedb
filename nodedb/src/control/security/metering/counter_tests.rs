use super::*;

fn test_event(user: &str, op: &str, tokens: u64) -> UsageEvent {
    UsageEvent {
        auth_user_id: user.into(),
        org_id: "acme".into(),
        tenant_id: 1,
        collection: "orders".into(),
        engine: "document_schemaless".into(),
        operation: op.into(),
        access: UsageAccess::Read,
        tokens,
        timestamp_secs: 0,
    }
}

#[test]
fn record_and_drain() {
    let counter = UsageCounter::new();
    counter.record(&test_event("u1", "point_get", 1));
    counter.record(&test_event("u1", "point_get", 1));
    counter.record(&test_event("u1", "vector_search", 20));

    assert_eq!(counter.total_tokens(), 22);

    let events = counter.drain();
    assert_eq!(events.len(), 2); // 2 unique bucket keys.
    assert_eq!(counter.total_tokens(), 0); // Reset after drain.

    let get_tokens: u64 = events
        .iter()
        .filter(|e| e.operation == "point_get")
        .map(|e| e.tokens)
        .sum();
    assert_eq!(get_tokens, 2);
}

#[test]
fn different_users_separate_buckets() {
    let counter = UsageCounter::new();
    counter.record(&test_event("u1", "point_get", 1));
    counter.record(&test_event("u2", "point_get", 1));

    let events = counter.drain();
    assert_eq!(events.len(), 2);
}

/// After the first `record()` call takes the slow (insert) path, every
/// subsequent call for the same dimension key must take the hash-lookup
/// fast path and still land in the same bucket with the correct total.
/// A borrow-vs-clone regression that produced a different owned key each
/// call (e.g. reintroducing a per-call `BucketKey` used only for
/// insertion, or a hash function that isn't stable per event) would
/// fragment these into separate buckets and this assertion would fail.
#[test]
fn repeated_fast_path_hits_accumulate_into_one_bucket() {
    let counter = UsageCounter::new();
    for _ in 0..1000 {
        counter.record(&test_event("u1", "point_get", 1));
    }

    assert_eq!(counter.total_tokens(), 1000);
    let events = counter.drain();
    assert_eq!(events.len(), 1, "all 1000 events must fold into one bucket");
    assert_eq!(events[0].tokens, 1000);
}

#[test]
fn drain_reclaims_buckets_and_allows_subsequent_billing() {
    let counter = UsageCounter::new();
    counter.record(&test_event("u1", "point_get", 5));
    counter.record(&test_event("u2", "point_get", 7));
    assert_eq!(counter.bucket_count(), 2);

    let first = counter.drain();
    assert_eq!(first.len(), 2);
    assert_eq!(counter.bucket_count(), 0);
    assert_eq!(counter.total_tokens(), 0);

    // Subsequent billing cycles must create fresh buckets normally.
    counter.record(&test_event("u3", "vector_search", 13));
    assert_eq!(counter.bucket_count(), 1);
    assert_eq!(counter.total_tokens(), 13);

    let second = counter.drain();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].auth_user_id, "u3");
    assert_eq!(second[0].tokens, 13);
    assert_eq!(counter.bucket_count(), 0);
}

#[test]
fn interval_high_watermark_routes_overflow_without_losing_billing() {
    let counter = UsageCounter::with_max_buckets(2);
    counter.record(&test_event("u1", "point_get", 10));
    counter.record(&test_event("u2", "point_get", 20));
    // Existing bucket continues to accumulate accurately even at cap.
    counter.record(&test_event("u1", "point_get", 5));
    // Excess distinct keys within one interval fold into the overflow sentinel.
    counter.record(&test_event("u3", "point_get", 30));
    counter.record(&test_event("u4", "point_get", 40));

    assert_eq!(counter.bucket_count(), 2);
    assert_eq!(counter.total_tokens(), 105);
    assert_eq!(counter.overflow_events(), 2);

    let events = counter.drain();
    assert_eq!(events.len(), 3);
    let sum: u64 = events.iter().map(|e| e.tokens).sum();
    assert_eq!(sum, 105);
    let overflow = events
        .iter()
        .find(|e| e.auth_user_id == "__overflow__")
        .expect("overflow sentinel event emitted");
    assert_eq!(overflow.tokens, 70);
    assert_eq!(counter.bucket_count(), 0);
    assert_eq!(counter.total_tokens(), 0);

    // After drain reclaims the interval table, new keys get dedicated
    // buckets again rather than remaining stuck in overflow.
    counter.record(&test_event("u3", "point_get", 50));
    assert_eq!(counter.bucket_count(), 1);
    let next = counter.drain();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].auth_user_id, "u3");
    assert_eq!(next[0].tokens, 50);
}

/// The access is part of the bucket key: a read and a write that share every
/// other dimension stay two events.
#[test]
fn a_read_and_a_write_of_one_operation_keep_separate_buckets() {
    let counter = UsageCounter::new();
    let write = UsageEvent {
        access: UsageAccess::Write,
        ..test_event("u1", "document_scan", 7)
    };
    counter.record(&test_event("u1", "document_scan", 2));
    counter.record(&write);
    counter.record(&write);

    let mut drained: Vec<_> = counter
        .drain()
        .into_iter()
        .map(|e| (e.access.as_str(), e.tokens))
        .collect();
    drained.sort_unstable();
    assert_eq!(drained, vec![("read", 2), ("write", 14)]);
}

/// Overflowed reads and writes fold into one sentinel each.
#[test]
fn overflow_keeps_reads_and_writes_apart() {
    let counter = UsageCounter::with_max_buckets(0);
    let write = UsageEvent {
        access: UsageAccess::Write,
        ..test_event("u2", "document_scan", 7)
    };
    counter.record(&test_event("u1", "document_scan", 2));
    counter.record(&write);

    let mut drained: Vec<_> = counter
        .drain()
        .into_iter()
        .map(|e| (e.operation, e.access.as_str(), e.tokens))
        .collect();
    drained.sort_unstable();
    assert_eq!(
        drained,
        vec![
            ("overflow".to_string(), "read", 2),
            ("overflow".to_string(), "write", 7)
        ]
    );
}
