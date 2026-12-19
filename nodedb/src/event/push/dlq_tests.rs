// SPDX-License-Identifier: BUSL-1.1

use super::*;

fn sample_entry(outbox_id: &str, target_key: &str, next_attempt_at_ms: u64) -> PushQueueEntry {
    PushQueueEntry {
        entry_id: 0,
        database_id: 1,
        tenant_id: 7,
        outbox_id: outbox_id.to_string(),
        target_key: target_key.to_string(),
        user_id: Some("u1".to_string()),
        title: "Hello".to_string(),
        body: "World".to_string(),
        data: vec![("k".to_string(), "v".to_string())],
        image_url: None,
        click_action: None,
        ttl_secs: 3600,
        priority: "high".to_string(),
        collapse_key: None,
        error_code: "UNAVAILABLE".to_string(),
        attempts: 1,
        next_attempt_at_ms,
        created_at_ms: 1000,
        resolved: false,
    }
}

#[test]
fn retry_queue_orders_by_due_timestamp_and_persists_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let mut q = PushRetryQueue::open(dir.path()).expect("open");
        q.enqueue(sample_entry("o1", "t1", 3000)).expect("enq 1");
        q.enqueue(sample_entry("o2", "t2", 1000)).expect("enq 2");
        q.enqueue(sample_entry("o3", "t3", 2000)).expect("enq 3");
        assert_eq!(q.len(), 3);
    }
    let mut q = PushRetryQueue::open(dir.path()).expect("reopen");
    assert_eq!(q.len(), 3);
    let due = q.take_due(2000, 10).expect("take_due");
    assert_eq!(due.len(), 2);
    assert_eq!(due[0].outbox_id, "o2");
    assert_eq!(due[1].outbox_id, "o3");
    assert_eq!(q.len(), 1);
}

#[test]
fn retry_queue_enqueue_batch_and_update_attempt_in_place() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut q = PushRetryQueue::open(dir.path()).expect("open");
    let ids = q
        .enqueue_batch(vec![
            sample_entry("o1", "t1", 1000),
            sample_entry("o2", "t2", 2000),
        ])
        .expect("enqueue_batch");
    assert_eq!(ids.len(), 2);
    assert_eq!(q.len(), 2);

    let mut updated = sample_entry("o1", "t1", 5000);
    updated.entry_id = ids[0];
    updated.attempts = 3;
    updated.error_code = "RATE_LIMIT".to_string();
    q.update_attempt(updated).expect("update_attempt");
    assert_eq!(q.len(), 2);

    let due = q.take_due(5000, 10).expect("take_due");
    assert_eq!(due.len(), 2);
    let o1 = due.iter().find(|e| e.entry_id == ids[0]).expect("o1");
    assert_eq!(o1.attempts, 3);
    assert_eq!(o1.error_code, "RATE_LIMIT");
}

#[test]
fn dlq_bounds_eviction_and_supports_claim_resolve_and_release() {
    let mut dlq = PushDlq::in_memory(2);
    let id1 = dlq.enqueue(sample_entry("o1", "t1", 0)).expect("enq 1");
    let id2 = dlq.enqueue(sample_entry("o2", "t2", 0)).expect("enq 2");
    let claimed = dlq.claim_unresolved(1, 7, 1);
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].entry_id, id1);

    let _id3 = dlq.enqueue(sample_entry("o3", "t3", 0)).expect("enq 3");
    let listed = dlq.list(1, 7, 10);
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().any(|e| e.entry_id == id1));
    assert!(!listed.iter().any(|e| e.entry_id == id2));

    dlq.release_claim(id1);
    let re_claimed = dlq.claim_unresolved(1, 7, 1);
    assert_eq!(re_claimed[0].entry_id, id1);

    assert!(dlq.resolve(id1).expect("resolve"));
    let unresolved = dlq.claim_unresolved(1, 7, 10);
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0].outbox_id, "o3");
}

#[test]
fn queue_entry_msgpack_never_contains_fcm_token() {
    let entry = sample_entry("o1", "t1", 1000);
    let bytes = zerompk::to_msgpack_vec(&entry).expect("encode");
    let text = String::from_utf8_lossy(&bytes);
    assert!(!text.contains("fcm_token"));
}

#[test]
fn retry_queue_lease_retains_across_reopen_and_ack_removes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let id = {
        let mut q = PushRetryQueue::open(dir.path()).expect("open");
        let id = q.enqueue(sample_entry("o1", "t1", 1000)).expect("enq");
        let leased = q.peek_due_and_lease(1000, 5000, 10).expect("lease");
        assert_eq!(leased.len(), 1);
        assert_eq!(leased[0].entry_id, id);
        assert_eq!(leased[0].next_attempt_at_ms, 6000);
        assert_eq!(q.len(), 1);
        assert!(
            q.peek_due_and_lease(5999, 5000, 10)
                .expect("not due")
                .is_empty()
        );
        id
    };
    let mut q = PushRetryQueue::open(dir.path()).expect("reopen");
    assert_eq!(q.len(), 1);
    assert!(
        q.peek_due_and_lease(5999, 5000, 10)
            .expect("not due")
            .is_empty()
    );
    let re_leased = q
        .peek_due_and_lease(6000, 5000, 10)
        .expect("due after lease");
    assert_eq!(re_leased.len(), 1);
    assert_eq!(re_leased[0].entry_id, id);
    q.ack_remove(id).expect("ack_remove");
    assert!(q.is_empty());
    drop(q);
    let q = PushRetryQueue::open(dir.path()).expect("reopen after ack");
    assert!(q.is_empty());
}

#[test]
fn dlq_enqueue_batch_evicts_oldest_to_stay_bounded() {
    let mut dlq = PushDlq::in_memory(3);
    let ids = dlq
        .enqueue_batch(vec![
            sample_entry("o1", "t1", 0),
            sample_entry("o2", "t2", 0),
        ])
        .expect("batch 1");
    assert_eq!(ids.len(), 2);
    let ids2 = dlq
        .enqueue_batch(vec![
            sample_entry("o3", "t3", 0),
            sample_entry("o4", "t4", 0),
            sample_entry("o5", "t5", 0),
        ])
        .expect("batch 2");
    assert_eq!(ids2.len(), 3);
    let remaining = dlq.list(1, 7, 10);
    assert_eq!(remaining.len(), 3);
    let outbox_ids: Vec<&str> = remaining.iter().map(|e| e.outbox_id.as_str()).collect();
    assert_eq!(outbox_ids, vec!["o3", "o4", "o5"]);
}
