// SPDX-License-Identifier: BUSL-1.1

//! Non-blocking FCM push outbox dispatcher and redb-backed retry loop.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use super::dlq::PushQueueEntry;
use super::error::PushError;
use super::fcm_validate::{
    DEFAULT_TTL_SECS, DeliveryOutcome, FcmSendRequest, FcmTarget, PushPriority,
    build_fcm_v1_payload_bytes,
};
use super::store_ops::{DeliveryStatusUpdate, now_unix_ms};
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use tokio::sync::watch;

/// Global concurrent outbound FCM requests across all tenants.
pub const GLOBAL_CONCURRENCY_LIMIT: usize = 256;
/// Concurrent outbound FCM requests per `(database_id, tenant_id)`.
pub const TENANT_CONCURRENCY_LIMIT: usize = 32;
/// Maximum retry attempts before promoting an entry to `PushDlq`.
pub const MAX_RETRIES: u32 = 5;
/// Base exponential backoff in milliseconds.
pub const BASE_BACKOFF_MS: u64 = 1_000;
/// Cap on exponential backoff in milliseconds.
pub const MAX_BACKOFF_MS: u64 = 60_000;
/// Cap on server `Retry-After` delay in milliseconds (5 minutes).
pub const MAX_RETRY_AFTER_MS: u64 = 300_000;
/// Poll interval for the background retry loop.
pub const RETRY_POLL_INTERVAL_MS: u64 = 500;
/// Maximum due entries drained per retry loop tick.
pub const RETRY_BATCH_SIZE: usize = 64;
/// Lease duration while a retry entry is being dispatched.
pub const RETRY_LEASE_MS: u64 = 30_000;

/// Resolved target for an outbox dispatch.
#[derive(Debug, Clone)]
pub struct ResolvedPushTarget {
    pub target_key: String,
    pub user_id: Option<String>,
    pub device_id: Option<String>,
    pub platform: Option<String>,
    pub target: FcmTarget,
}

/// Logical push notification request read from `_push_outbox`.
#[derive(Debug, Clone)]
pub struct PushOutboxItem {
    pub database_id: u64,
    pub tenant_id: u64,
    pub outbox_id: String,
    pub title: String,
    pub body: String,
    pub data: Vec<(String, String)>,
    pub image_url: Option<String>,
    pub click_action: Option<String>,
    pub ttl_secs: u32,
    pub priority: PushPriority,
    pub collapse_key: Option<String>,
    pub targets: Vec<ResolvedPushTarget>,
}

impl PushOutboxItem {
    /// Build an [`FcmSendRequest`] for a specific resolved target.
    pub fn to_send_request(&self, target: FcmTarget) -> FcmSendRequest {
        FcmSendRequest {
            target,
            title: self.title.clone(),
            body: self.body.clone(),
            data: self.data.iter().cloned().collect(),
            image_url: self.image_url.clone(),
            click_action: self.click_action.clone(),
            ttl_secs: Some(if self.ttl_secs == 0 {
                DEFAULT_TTL_SECS
            } else {
                self.ttl_secs
            }),
            priority: self.priority,
            collapse_key: self.collapse_key.clone(),
        }
    }

    fn to_queue_entry(
        &self,
        resolved: &ResolvedPushTarget,
        error_code: String,
        attempts: u32,
        next_attempt_at_ms: u64,
        created_at_ms: u64,
    ) -> PushQueueEntry {
        PushQueueEntry {
            entry_id: 0,
            database_id: self.database_id,
            tenant_id: self.tenant_id,
            outbox_id: self.outbox_id.clone(),
            target_key: resolved.target_key.clone(),
            user_id: resolved.user_id.clone(),
            title: self.title.clone(),
            body: self.body.clone(),
            data: self.data.clone(),
            image_url: self.image_url.clone(),
            click_action: self.click_action.clone(),
            ttl_secs: self.ttl_secs,
            priority: match self.priority {
                PushPriority::High => "high".to_string(),
                PushPriority::Normal => "normal".to_string(),
            },
            collapse_key: self.collapse_key.clone(),
            error_code,
            attempts,
            next_attempt_at_ms,
            created_at_ms,
            resolved: false,
        }
    }
}

/// Parse push priority case-insensitively (`"normal"` vs default `"high"`).
pub fn parse_priority(raw: &str) -> PushPriority {
    if raw.trim().eq_ignore_ascii_case("normal") {
        PushPriority::Normal
    } else {
        PushPriority::High
    }
}

/// Bounded exponential backoff combined with server `Retry-After` if present.
pub fn compute_retry_delay_ms(attempts: u32, retry_after: Option<Duration>) -> u64 {
    let shift = attempts.saturating_sub(1).min(16);
    let exp_ms = BASE_BACKOFF_MS
        .saturating_mul(1u64 << shift)
        .min(MAX_BACKOFF_MS);
    let header_ms = retry_after
        .map(|d| d.as_millis().min(u128::from(MAX_RETRY_AFTER_MS)) as u64)
        .unwrap_or(0);
    exp_ms.max(header_ms)
}

/// Per-scope concurrency limiter enforcing global (256) and per-tenant (32) bounds.
pub struct PushConcurrency {
    global: Arc<Semaphore>,
    tenants: Mutex<HashMap<(u64, u64), Arc<Semaphore>>>,
}

impl Default for PushConcurrency {
    fn default() -> Self {
        Self::new()
    }
}

impl PushConcurrency {
    pub fn new() -> Self {
        Self {
            global: Arc::new(Semaphore::new(GLOBAL_CONCURRENCY_LIMIT)),
            tenants: Mutex::new(HashMap::new()),
        }
    }

    pub async fn acquire(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> Option<(
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    )> {
        let tenant_sem = {
            let mut map = self.tenants.lock().ok()?;
            Arc::clone(
                map.entry((database_id, tenant_id))
                    .or_insert_with(|| Arc::new(Semaphore::new(TENANT_CONCURRENCY_LIMIT))),
            )
        };
        let global_permit = Arc::clone(&self.global).acquire_owned().await.ok()?;
        let tenant_permit = tenant_sem.acquire_owned().await.ok()?;
        Some((global_permit, tenant_permit))
    }
}

/// Abstraction over FCM transport, OAuth cache, device invalidation, and queues.
pub trait PushDispatchSink: Send + Sync {
    fn is_already_sent(&self, outbox_id: &str, target_key: &str) -> bool;
    fn get_oauth_token(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
    ) -> impl Future<Output = Result<String, PushError>> + Send;
    fn invalidate_oauth(&self, database_id: DatabaseId, tenant_id: u64);
    fn send_fcm(
        &self,
        access_token: &str,
        req: &FcmSendRequest,
    ) -> impl Future<Output = Result<DeliveryOutcome, PushError>> + Send;
    fn record_status(&self, update: &DeliveryStatusUpdate<'_>);
    fn record_provider_ok(&self, database_id: DatabaseId, tenant_id: u64, at_ms: i64);
    fn record_provider_error(&self, database_id: DatabaseId, tenant_id: u64, error: String);
    fn invalidate_device(&self, device_id: &str);
    fn enqueue_retry(&self, entry: PushQueueEntry);
    fn enqueue_dlq(&self, entry: PushQueueEntry);
}

/// Outcome of handling a single push target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetDispatchResult {
    SkippedAlreadySent,
    Sent,
    Unregistered,
    FailedPermanent,
    Retrying,
    DeadLettered,
}

/// Dispatch all targets in `item` concurrently with payload validation and
/// global/per-tenant semaphore limits.
pub async fn dispatch_outbox_item<S: PushDispatchSink>(
    item: &PushOutboxItem,
    sink: &S,
    concurrency: &PushConcurrency,
) -> Result<Vec<TargetDispatchResult>, PushError> {
    use futures::stream::{FuturesUnordered, StreamExt};

    let mut futs = FuturesUnordered::new();
    for target in &item.targets {
        futs.push(async move {
            let req = item.to_send_request(target.target.clone());
            if let Err(err) = build_fcm_v1_payload_bytes(&req) {
                let msg = err.to_string();
                sink.record_status(&DeliveryStatusUpdate {
                    outbox_id: &item.outbox_id,
                    target_key: &target.target_key,
                    user_id: target.user_id.as_deref(),
                    platform: target.platform.as_deref(),
                    status: "failed",
                    fcm_message_id: None,
                    error_code: Some(&msg),
                    attempts: 0,
                });
                return TargetDispatchResult::FailedPermanent;
            }
            if sink.is_already_sent(&item.outbox_id, &target.target_key) {
                return TargetDispatchResult::SkippedAlreadySent;
            }
            let Some(_permits) = concurrency.acquire(item.database_id, item.tenant_id).await else {
                return TargetDispatchResult::DeadLettered;
            };
            handle_single_target(item, target, &req, sink, 1, now_unix_ms()).await
        });
    }
    let mut results = Vec::with_capacity(item.targets.len());
    while let Some(res) = futs.next().await {
        results.push(res);
    }
    Ok(results)
}

/// Execute a single target send and apply the FCM error classification rules.
pub async fn handle_single_target<S: PushDispatchSink>(
    item: &PushOutboxItem,
    target: &ResolvedPushTarget,
    req: &FcmSendRequest,
    sink: &S,
    attempts: u32,
    now_ms: u64,
) -> TargetDispatchResult {
    let db_id = DatabaseId::new(item.database_id);
    let record = |status: &str, msg_id: Option<&str>, error_code: Option<&str>| {
        sink.record_status(&DeliveryStatusUpdate {
            outbox_id: &item.outbox_id,
            target_key: &target.target_key,
            user_id: target.user_id.as_deref(),
            platform: target.platform.as_deref(),
            status,
            fcm_message_id: msg_id,
            error_code,
            attempts,
        });
    };
    let token = match sink.get_oauth_token(db_id, item.tenant_id).await {
        Ok(tok) => tok,
        Err(err) => {
            let msg = err.to_string();
            sink.record_provider_error(db_id, item.tenant_id, msg.clone());
            if target.target_key.starts_with("raw:") {
                record("failed", None, Some("TOKEN_RETRY_UNSUPPORTED"));
                return TargetDispatchResult::FailedPermanent;
            }
            if matches!(err, PushError::TokenExchange { .. }) && attempts < MAX_RETRIES {
                let delay = compute_retry_delay_ms(attempts, None);
                record("retrying", None, Some(&msg));
                sink.enqueue_retry(item.to_queue_entry(
                    target,
                    msg,
                    attempts,
                    now_ms.saturating_add(delay),
                    now_ms,
                ));
                return TargetDispatchResult::Retrying;
            }
            record("failed", None, Some(&msg));
            sink.enqueue_dlq(item.to_queue_entry(target, msg, attempts, now_ms, now_ms));
            return TargetDispatchResult::DeadLettered;
        }
    };

    let mut outcome = match sink.send_fcm(&token, req).await {
        Ok(out) => out,
        Err(err) => {
            let msg = err.to_string();
            sink.record_provider_error(db_id, item.tenant_id, msg.clone());
            record("failed", None, Some(&msg));
            return TargetDispatchResult::FailedPermanent;
        }
    };

    // On 401 AuthExpired: evict OAuth cache and retry exactly once.
    if matches!(outcome, DeliveryOutcome::AuthExpired) {
        sink.invalidate_oauth(db_id, item.tenant_id);
        match sink.get_oauth_token(db_id, item.tenant_id).await {
            Ok(fresh_token) => {
                outcome = match sink.send_fcm(&fresh_token, req).await {
                    Ok(out) => out,
                    Err(err) => {
                        let msg = err.to_string();
                        sink.record_provider_error(db_id, item.tenant_id, msg.clone());
                        record("failed", None, Some(&msg));
                        return TargetDispatchResult::FailedPermanent;
                    }
                };
            }
            Err(err) => {
                let msg = err.to_string();
                sink.record_provider_error(db_id, item.tenant_id, msg.clone());
                if target.target_key.starts_with("raw:") {
                    record("failed", None, Some("TOKEN_RETRY_UNSUPPORTED"));
                    return TargetDispatchResult::FailedPermanent;
                }
                record("failed", None, Some(&msg));
                sink.enqueue_dlq(item.to_queue_entry(target, msg, attempts, now_ms, now_ms));
                return TargetDispatchResult::DeadLettered;
            }
        }
    }

    match outcome {
        DeliveryOutcome::Sent { message_id } => {
            sink.record_provider_ok(db_id, item.tenant_id, now_ms as i64);
            record("sent", Some(&message_id), None);
            TargetDispatchResult::Sent
        }
        DeliveryOutcome::InvalidToken { .. } => {
            if let Some(device_id) = &target.device_id {
                sink.invalidate_device(device_id);
            }
            record("unregistered", None, Some("UNREGISTERED"));
            TargetDispatchResult::Unregistered
        }
        DeliveryOutcome::PermanentPayloadError { error_code, .. } => {
            // Do NOT invalidate the device on payload errors.
            record("failed", None, Some(&error_code));
            TargetDispatchResult::FailedPermanent
        }
        DeliveryOutcome::AuthExpired => {
            sink.record_provider_error(db_id, item.tenant_id, "AUTH_EXPIRED".to_string());
            if target.target_key.starts_with("raw:") {
                record("failed", None, Some("TOKEN_RETRY_UNSUPPORTED"));
                return TargetDispatchResult::FailedPermanent;
            }
            record("failed", None, Some("AUTH_EXPIRED"));
            sink.enqueue_dlq(item.to_queue_entry(
                target,
                "AUTH_EXPIRED".to_string(),
                attempts,
                now_ms,
                now_ms,
            ));
            TargetDispatchResult::DeadLettered
        }
        DeliveryOutcome::PermanentConfigError { error_code } => {
            sink.record_provider_error(db_id, item.tenant_id, error_code.clone());
            record("failed", None, Some(&error_code));
            TargetDispatchResult::FailedPermanent
        }
        DeliveryOutcome::Retryable {
            retry_after,
            error_code,
        } => {
            if target.target_key.starts_with("raw:") {
                // Raw FCM tokens must never enter durable retry queues.
                record("failed", None, Some("TOKEN_RETRY_UNSUPPORTED"));
                TargetDispatchResult::FailedPermanent
            } else if attempts >= MAX_RETRIES {
                record("failed", None, Some(&error_code));
                sink.enqueue_dlq(item.to_queue_entry(target, error_code, attempts, now_ms, now_ms));
                TargetDispatchResult::DeadLettered
            } else {
                let delay = compute_retry_delay_ms(attempts, retry_after);
                let next_attempt_at_ms = now_ms.saturating_add(delay);
                record("retrying", None, Some(&error_code));
                sink.enqueue_retry(item.to_queue_entry(
                    target,
                    error_code,
                    attempts,
                    next_attempt_at_ms,
                    now_ms,
                ));
                TargetDispatchResult::Retrying
            }
        }
    }
}

/// Spawn the background retry loop that drains due entries from `PushRetryQueue`,
/// promotes entries past [`MAX_RETRIES`] to `PushDlq`, and stops cleanly on `shutdown`.
pub fn spawn_push_retry_loop(
    state: Arc<SharedState>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        use futures::stream::{FuturesUnordered, StreamExt};
        let mut interval = tokio::time::interval(Duration::from_millis(RETRY_POLL_INTERVAL_MS));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        debug!("push retry loop shutting down");
                        break;
                    }
                }
                _ = interval.tick() => {
                    let Some(queues) = state.push_queues.get().cloned() else {
                        continue;
                    };
                    let concurrency = Arc::clone(&queues.concurrency);
                    let mut owned_leases = HashMap::new();
                    for (db_id, _) in state.push_providers.list_scopes() {
                        let key = db_id.as_u64();
                        if owned_leases.contains_key(&key) { continue; }
                        if let Some(lease) = crate::event::cdc::sink_owner::sink_lease(
                            &state, db_id, super::store_ops::PUSH_OUTBOX_STREAM,
                        ) { owned_leases.insert(key, lease); }
                    }
                    let owned_dbs: std::collections::HashSet<u64> = owned_leases.keys().copied().collect();
                    let now_ms = now_unix_ms();
                    let due = match tokio::task::spawn_blocking(move || {
                        let Ok(mut q) = queues.retry_queue.lock() else { return Ok(Vec::new()); };
                        q.peek_due_and_lease_filtered(now_ms, RETRY_LEASE_MS, RETRY_BATCH_SIZE, |db| owned_dbs.contains(&db))
                    }).await {
                        Ok(Ok(entries)) => entries,
                        Ok(Err(e)) => { warn!(error = %e, "failed to lease due push retry entries"); continue; }
                        Err(e) => { warn!(error = %e, "push retry peek_due_and_lease task failed"); continue; }
                    };
                    let mut futs = FuturesUnordered::new();
                    for entry in due {
                        let Some(&lease) = owned_leases.get(&entry.database_id) else { continue; };
                        let db_id = DatabaseId::new(entry.database_id);
                        let (state, concurrency, shutdown) = (Arc::clone(&state), &concurrency, shutdown.clone());
                        futs.push(async move {
                            if *shutdown.borrow() { return; }
                            let fence = crate::event::cdc::sink_owner::SinkFence {
                                state: &state, database_id: db_id,
                                stream_name: super::store_ops::PUSH_OUTBOX_STREAM, lease,
                            };
                            if !fence.holds() { return; }
                            let Some(_p) = concurrency.acquire(entry.database_id, entry.tenant_id).await else { return; };
                            super::worker_retry::process_due_retry_entry(&state, entry, now_unix_ms()).await;
                        });
                    }
                    loop {
                        tokio::select! {
                            _ = shutdown.changed() => if *shutdown.borrow() { break; },
                            item = futs.next() => if item.is_none() { break; },
                        }
                    }
                }

            }
        }
    })
}

#[cfg(test)]
#[path = "worker_tests.rs"]
mod tests;
