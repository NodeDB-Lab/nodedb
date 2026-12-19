// SPDX-License-Identifier: BUSL-1.1

//! Durable persistence helpers for background FCM push retry execution.

use super::dlq::PushQueueEntry;
use super::store_ops::{DeliveryStatusUpdate, upsert_delivery_status};
use super::types::PushProviderKey;
use super::worker::compute_retry_delay_ms;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

pub(super) fn delivery_update<'a>(
    entry: &'a PushQueueEntry,
    platform: Option<&'a str>,
    status: &'a str,
    fcm_message_id: Option<&'a str>,
    error_code: Option<&'a str>,
) -> DeliveryStatusUpdate<'a> {
    DeliveryStatusUpdate {
        outbox_id: &entry.outbox_id,
        target_key: &entry.target_key,
        user_id: entry.user_id.as_deref(),
        platform,
        status,
        fcm_message_id,
        error_code,
        attempts: entry.attempts,
    }
}

pub(super) async fn ack_remove_retry(state: &SharedState, entry_id: u64) {
    let Some(queues) = state.push_queues.get().cloned() else {
        return;
    };
    let res = tokio::task::spawn_blocking(move || match queues.retry_queue.lock() {
        Ok(mut q) => q.ack_remove(entry_id).map_err(|e| e.to_string()),
        Err(_) => Err("push retry queue lock poisoned".to_string()),
    })
    .await;
    match res {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!(entry_id, error = %e, "failed to ack_remove push retry entry");
        }
        Err(e) => {
            tracing::warn!(entry_id, error = %e, "push retry ack_remove task failed");
        }
    }
}

pub(super) async fn record_status_and_ack(
    state: &SharedState,
    db_id: DatabaseId,
    tenant_id: TenantId,
    entry_id: u64,
    update: &DeliveryStatusUpdate<'_>,
) {
    if let Err(e) = upsert_delivery_status(state, db_id, tenant_id, update).await {
        tracing::warn!(
            entry_id,
            status = update.status,
            error = %e,
            "failed to upsert push delivery status; leaving retry entry leased"
        );
        return;
    }
    ack_remove_retry(state, entry_id).await;
}

pub(super) async fn update_retry_in_place(state: &SharedState, entry: PushQueueEntry) -> bool {
    let Some(queues) = state.push_queues.get().cloned() else {
        return false;
    };
    let entry_id = entry.entry_id;
    let res = tokio::task::spawn_blocking(move || match queues.retry_queue.lock() {
        Ok(mut q) => q.update_attempt(entry).map_err(|e| e.to_string()),
        Err(_) => Err("push retry queue lock poisoned".to_string()),
    })
    .await;
    match res {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            tracing::warn!(entry_id, error = %e, "failed to update push retry entry");
            false
        }
        Err(e) => {
            tracing::warn!(entry_id, error = %e, "push retry update task failed");
            false
        }
    }
}

pub(super) async fn enqueue_dlq_entry(
    state: &SharedState,
    _provider_key: &PushProviderKey,
    mut entry: PushQueueEntry,
    error_code: String,
) -> bool {
    let entry_id = entry.entry_id;
    entry.error_code = error_code;
    let Some(queues) = state.push_queues.get().cloned() else {
        return false;
    };
    let res = tokio::task::spawn_blocking(move || match queues.dlq.lock() {
        Ok(mut dlq) => dlq.enqueue(entry).map(|_| ()).map_err(|e| e.to_string()),
        Err(_) => Err("push dlq lock poisoned".to_string()),
    })
    .await;
    match res {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            tracing::warn!(entry_id, error = %e, "failed to enqueue push DLQ entry");
            false
        }
        Err(e) => {
            tracing::warn!(entry_id, error = %e, "push DLQ enqueue task failed");
            false
        }
    }
}

pub(super) async fn fail_and_dlq(
    state: &SharedState,
    provider_key: &PushProviderKey,
    entry: PushQueueEntry,
    platform: Option<&str>,
    error_code: String,
) {
    let entry_id = entry.entry_id;
    let db_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);
    let status_ok = match upsert_delivery_status(
        state,
        db_id,
        tenant_id,
        &delivery_update(&entry, platform, "failed", None, Some(&error_code)),
    )
    .await
    {
        Ok(()) => true,
        Err(e) => {
            tracing::warn!(
                entry_id,
                error = %e,
                "failed to upsert failed push delivery status before DLQ"
            );
            false
        }
    };
    let dlq_ok = enqueue_dlq_entry(state, provider_key, entry, error_code).await;
    if status_ok && dlq_ok {
        ack_remove_retry(state, entry_id).await;
    }
}

pub(super) async fn retry_or_dlq(
    state: &SharedState,
    provider_key: &PushProviderKey,
    mut entry: PushQueueEntry,
    platform: Option<&str>,
    error_code: String,
    retry_after: Option<std::time::Duration>,
    now_ms: u64,
) {
    entry.attempts = entry.attempts.saturating_add(1);
    entry.error_code = error_code.clone();
    if entry.attempts >= super::worker::MAX_RETRIES {
        fail_and_dlq(state, provider_key, entry, platform, error_code).await;
        return;
    }
    let delay = compute_retry_delay_ms(entry.attempts, retry_after);
    entry.next_attempt_at_ms = now_ms.saturating_add(delay);
    let db_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);
    if let Err(e) = upsert_delivery_status(
        state,
        db_id,
        tenant_id,
        &delivery_update(&entry, platform, "retrying", None, Some(&error_code)),
    )
    .await
    {
        tracing::warn!(
            entry_id = entry.entry_id,
            error = %e,
            "failed to upsert retrying push delivery status"
        );
    }
    let entry_id = entry.entry_id;
    if !update_retry_in_place(state, entry).await {
        tracing::warn!(entry_id, "failed to persist updated push retry entry");
    }
}
