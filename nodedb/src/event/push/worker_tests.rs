// SPDX-License-Identifier: BUSL-1.1

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct MockSink {
    outcomes: Mutex<VecDeque<DeliveryOutcome>>,
    oauth_invalidations: AtomicUsize,
    invalidated_devices: Mutex<Vec<String>>,
    statuses: Mutex<Vec<(String, String, String)>>,
    retries: Mutex<Vec<PushQueueEntry>>,
    dlq: Mutex<Vec<PushQueueEntry>>,
    provider_errors: AtomicUsize,
}

impl MockSink {
    fn new(outcomes: Vec<DeliveryOutcome>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into()),
            oauth_invalidations: AtomicUsize::new(0),
            invalidated_devices: Mutex::new(Vec::new()),
            statuses: Mutex::new(Vec::new()),
            retries: Mutex::new(Vec::new()),
            dlq: Mutex::new(Vec::new()),
            provider_errors: AtomicUsize::new(0),
        }
    }
}

impl PushDispatchSink for MockSink {
    fn is_already_sent(&self, _outbox_id: &str, _target_key: &str) -> bool {
        false
    }
    async fn get_oauth_token(
        &self,
        _database_id: DatabaseId,
        _tenant_id: u64,
    ) -> Result<String, PushError> {
        Ok("tok".to_string())
    }
    fn invalidate_oauth(&self, _database_id: DatabaseId, _tenant_id: u64) {
        self.oauth_invalidations.fetch_add(1, Ordering::Relaxed);
    }
    async fn send_fcm(
        &self,
        _access_token: &str,
        _req: &FcmSendRequest,
    ) -> Result<DeliveryOutcome, PushError> {
        Ok(self
            .outcomes
            .lock()
            .expect("lock")
            .pop_front()
            .unwrap_or(DeliveryOutcome::Sent {
                message_id: "projects/p/messages/1".to_string(),
            }))
    }
    fn record_status(&self, update: &DeliveryStatusUpdate<'_>) {
        self.statuses.lock().expect("lock").push((
            update.outbox_id.to_string(),
            update.target_key.to_string(),
            update.status.to_string(),
        ));
    }
    fn record_provider_ok(&self, _database_id: DatabaseId, _tenant_id: u64, _at_ms: i64) {}
    fn record_provider_error(&self, _database_id: DatabaseId, _tenant_id: u64, _error: String) {
        self.provider_errors.fetch_add(1, Ordering::Relaxed);
    }
    fn invalidate_device(&self, device_id: &str) {
        self.invalidated_devices
            .lock()
            .expect("lock")
            .push(device_id.to_string());
    }
    fn enqueue_retry(&self, entry: PushQueueEntry) {
        self.retries.lock().expect("lock").push(entry);
    }
    fn enqueue_dlq(&self, entry: PushQueueEntry) {
        self.dlq.lock().expect("lock").push(entry);
    }
}

fn sample_item() -> (PushOutboxItem, ResolvedPushTarget) {
    let target = ResolvedPushTarget {
        target_key: "dev-1".to_string(),
        user_id: Some("u1".to_string()),
        device_id: Some("dev-1".to_string()),
        platform: Some("android".to_string()),
        target: FcmTarget::Token("fcm-token-abc".to_string()),
    };
    let item = PushOutboxItem {
        database_id: 1,
        tenant_id: 42,
        outbox_id: "out-1".to_string(),
        title: "Hi".to_string(),
        body: "Body".to_string(),
        data: vec![],
        image_url: None,
        click_action: None,
        ttl_secs: 60,
        priority: PushPriority::High,
        collapse_key: None,
        targets: vec![target.clone()],
    };
    (item, target)
}

#[tokio::test]
async fn retry_after_429_enqueues_immediately_without_blocking() {
    let sink = MockSink::new(vec![DeliveryOutcome::Retryable {
        retry_after: Some(Duration::from_secs(30)),
        error_code: "QUOTA_EXCEEDED".to_string(),
    }]);
    let (item, target) = sample_item();
    let req = item.to_send_request(target.target.clone());
    let res = handle_single_target(&item, &target, &req, &sink, 1, 10_000).await;
    assert_eq!(res, TargetDispatchResult::Retrying);
    let retries = sink.retries.lock().expect("lock");
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].next_attempt_at_ms, 40_000);
    assert_eq!(retries[0].error_code, "QUOTA_EXCEEDED");
}

#[tokio::test]
async fn auth_expired_401_invalidates_oauth_and_succeeds_on_single_retry() {
    let sink = MockSink::new(vec![
        DeliveryOutcome::AuthExpired,
        DeliveryOutcome::Sent {
            message_id: "projects/p/messages/ok".to_string(),
        },
    ]);
    let (item, target) = sample_item();
    let req = item.to_send_request(target.target.clone());
    let res = handle_single_target(&item, &target, &req, &sink, 1, 10_000).await;
    assert_eq!(res, TargetDispatchResult::Sent);
    assert_eq!(sink.oauth_invalidations.load(Ordering::Relaxed), 1);
    assert!(sink.dlq.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn unregistered_invalidates_device_while_payload_error_leaves_it_active() {
    let (item, target) = sample_item();
    let req = item.to_send_request(target.target.clone());

    let sink_unreg = MockSink::new(vec![DeliveryOutcome::InvalidToken {
        error_code: "UNREGISTERED".to_string(),
    }]);
    let res = handle_single_target(&item, &target, &req, &sink_unreg, 1, 10_000).await;
    assert_eq!(res, TargetDispatchResult::Unregistered);
    assert_eq!(
        *sink_unreg.invalidated_devices.lock().expect("lock"),
        vec!["dev-1".to_string()]
    );

    let sink_payload = MockSink::new(vec![DeliveryOutcome::PermanentPayloadError {
        error_code: "INVALID_ARGUMENT".to_string(),
        detail: String::new(),
    }]);
    let res2 = handle_single_target(&item, &target, &req, &sink_payload, 1, 10_000).await;
    assert_eq!(res2, TargetDispatchResult::FailedPermanent);
    assert!(
        sink_payload
            .invalidated_devices
            .lock()
            .expect("lock")
            .is_empty()
    );
}

#[tokio::test]
async fn dispatch_outbox_item_records_bad_target_and_continues_batch() {
    let (mut item, good) = sample_item();
    let bad = ResolvedPushTarget {
        target_key: "bad-dev".to_string(),
        user_id: Some("u2".to_string()),
        device_id: Some("bad-dev".to_string()),
        platform: Some("ios".to_string()),
        target: FcmTarget::Token("   ".to_string()),
    };
    item.targets = vec![bad, good];
    let sink = MockSink::new(vec![DeliveryOutcome::Sent {
        message_id: "projects/p/messages/ok".to_string(),
    }]);
    let results = dispatch_outbox_item(&item, &sink, &PushConcurrency::new())
        .await
        .expect("batch continues past invalid target");
    assert_eq!(
        results,
        vec![
            TargetDispatchResult::FailedPermanent,
            TargetDispatchResult::Sent,
        ]
    );
    assert_eq!(
        *sink.statuses.lock().expect("lock"),
        vec![
            (
                "out-1".to_string(),
                "bad-dev".to_string(),
                "failed".to_string()
            ),
            ("out-1".to_string(), "dev-1".to_string(), "sent".to_string()),
        ]
    );
}

#[test]
fn parse_priority_is_case_insensitive() {
    assert_eq!(parse_priority("NORMAL"), PushPriority::Normal);
    assert_eq!(parse_priority("Normal"), PushPriority::Normal);
    assert_eq!(parse_priority("normal"), PushPriority::Normal);
    assert_eq!(parse_priority("HIGH"), PushPriority::High);
    assert_eq!(parse_priority("unknown"), PushPriority::High);
}

#[tokio::test]
async fn saturated_tenant_does_not_starve_other_tenant() {
    let concurrency = PushConcurrency::new();
    let mut held = Vec::new();
    for _ in 0..TENANT_CONCURRENCY_LIMIT {
        held.push(
            concurrency
                .acquire(1, 100)
                .await
                .expect("tenant 100 permit"),
        );
    }

    // Tenant 100 is saturated; an extra waiter must block on its tenant semaphore
    // rather than holding a global permit.
    let waiter = tokio::time::timeout(Duration::from_millis(50), concurrency.acquire(1, 100)).await;
    assert!(
        waiter.is_err(),
        "saturated tenant must block on tenant permit"
    );

    // Tenant 200 can still acquire a permit immediately.
    let other = tokio::time::timeout(Duration::from_millis(50), concurrency.acquire(1, 200))
        .await
        .expect("tenant 200 should not starve")
        .expect("tenant 200 permit");
    drop(other);
    drop(held);
}
