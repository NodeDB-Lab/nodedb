// SPDX-License-Identifier: BUSL-1.1

//! Background retry execution for due [`PushQueueEntry`] items drained from
//! [`super::dlq::PushRetryQueue`].

use std::sync::Arc;

use super::dlq::PushQueueEntry;
use super::fcm_validate::{DEFAULT_TTL_SECS, DeliveryOutcome, FcmSendRequest, FcmTarget};
use super::secret::open_fcm_private_key;
use super::store_ops::{
    DeliveryStatusUpdate, fetch_active_devices_for_users, is_delivery_already_sent,
    mark_device_invalidated, upsert_delivery_status,
};
use super::types::PushProviderKey;
use super::worker::{MAX_RETRIES, compute_retry_delay_ms, parse_priority};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

fn delivery_update<'a>(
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

fn enqueue_dlq_entry(
    state: &SharedState,
    provider_key: &PushProviderKey,
    mut entry: PushQueueEntry,
    error_code: String,
) {
    state
        .push_providers
        .record_error(provider_key, error_code.clone());
    entry.error_code = error_code;
    if let Some(queues) = state.push_queues.get()
        && let Ok(mut dlq) = queues.dlq.lock()
    {
        let _ = dlq.enqueue(entry);
    }
}

async fn fail_and_dlq(
    state: &SharedState,
    provider_key: &PushProviderKey,
    entry: PushQueueEntry,
    platform: Option<&str>,
    error_code: String,
) {
    let db_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);
    let _ = upsert_delivery_status(
        state,
        db_id,
        tenant_id,
        &delivery_update(&entry, platform, "failed", None, Some(&error_code)),
    )
    .await;
    enqueue_dlq_entry(state, provider_key, entry, error_code);
}

/// Process a single due retry entry popped from `PushRetryQueue`.
pub(super) async fn process_due_retry_entry(
    state: &Arc<SharedState>,
    mut entry: PushQueueEntry,
    now_ms: u64,
) {
    let Some(queues) = state.push_queues.get() else {
        return;
    };
    let db_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);

    if matches!(
        is_delivery_already_sent(state, db_id, tenant_id, &entry.outbox_id, &entry.target_key)
            .await,
        Ok(true)
    ) {
        return;
    }

    let Some(provider) = state.push_providers.get_fcm(db_id, entry.tenant_id) else {
        let _ = upsert_delivery_status(
            state,
            db_id,
            tenant_id,
            &DeliveryStatusUpdate {
                outbox_id: &entry.outbox_id,
                target_key: &entry.target_key,
                user_id: entry.user_id.as_deref(),
                platform: None,
                status: "failed",
                fcm_message_id: None,
                error_code: Some("PROVIDER_REMOVED"),
                attempts: entry.attempts,
            },
        )
        .await;
        return;
    };
    let provider_key = PushProviderKey::fcm(db_id, entry.tenant_id);

    let (target, device_id, platform) = if let Some(topic) = entry.target_key.strip_prefix("topic:")
    {
        (FcmTarget::Topic(topic.to_string()), None, None)
    } else if let Some(user_id) = &entry.user_id {
        let devices =
            fetch_active_devices_for_users(state, db_id, tenant_id, std::slice::from_ref(user_id))
                .await
                .unwrap_or_default();
        let Some(dev) = devices
            .into_iter()
            .find(|d| d.device_id == entry.target_key)
        else {
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &DeliveryStatusUpdate {
                    outbox_id: &entry.outbox_id,
                    target_key: &entry.target_key,
                    user_id: entry.user_id.as_deref(),
                    platform: None,
                    status: "unregistered",
                    fcm_message_id: None,
                    error_code: Some("DEVICE_INACTIVE"),
                    attempts: entry.attempts,
                },
            )
            .await;
            return;
        };
        (
            FcmTarget::Token(dev.fcm_token),
            Some(dev.device_id),
            dev.platform,
        )
    } else {
        let _ = upsert_delivery_status(
            state,
            db_id,
            tenant_id,
            &DeliveryStatusUpdate {
                outbox_id: &entry.outbox_id,
                target_key: &entry.target_key,
                user_id: None,
                platform: None,
                status: "unregistered",
                fcm_message_id: None,
                error_code: Some("NO_USER_ID"),
                attempts: entry.attempts,
            },
        )
        .await;
        return;
    };

    let req = FcmSendRequest {
        target,
        title: entry.title.clone(),
        body: entry.body.clone(),
        data: entry.data.iter().cloned().collect(),
        image_url: entry.image_url.clone(),
        click_action: entry.click_action.clone(),
        ttl_secs: Some(if entry.ttl_secs == 0 {
            DEFAULT_TTL_SECS
        } else {
            entry.ttl_secs
        }),
        priority: parse_priority(&entry.priority),
        collapse_key: entry.collapse_key.clone(),
    };

    let Some(kek) = state.remote_sources.credential_kek.as_deref() else {
        fail_and_dlq(
            state,
            &provider_key,
            entry,
            platform.as_deref(),
            "ENCRYPTION_KEY_MISSING".to_string(),
        )
        .await;
        return;
    };
    let private_key_pem = match open_fcm_private_key(Some(kek), &provider) {
        Ok(pem) => pem,
        Err(err) => {
            fail_and_dlq(
                state,
                &provider_key,
                entry,
                platform.as_deref(),
                err.to_string(),
            )
            .await;
            return;
        }
    };
    let client = match state.fcm_oauth_cache.fcm_client() {
        Ok(c) => c,
        Err(err) => {
            fail_and_dlq(
                state,
                &provider_key,
                entry,
                platform.as_deref(),
                err.to_string(),
            )
            .await;
            return;
        }
    };

    let token = match state
        .fcm_oauth_cache
        .get_token(
            db_id,
            entry.tenant_id,
            &private_key_pem,
            &provider.private_key_id,
            &provider.client_email,
        )
        .await
    {
        Ok(tok) => tok,
        Err(err) => {
            fail_and_dlq(
                state,
                &provider_key,
                entry,
                platform.as_deref(),
                err.to_string(),
            )
            .await;
            return;
        }
    };

    let mut outcome = match client.send(&provider.project_id, &token, &req).await {
        Ok(o) => o,
        Err(err) => {
            let msg = err.to_string();
            state
                .push_providers
                .record_error(&provider_key, msg.clone());
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &DeliveryStatusUpdate {
                    outbox_id: &entry.outbox_id,
                    target_key: &entry.target_key,
                    user_id: entry.user_id.as_deref(),
                    platform: platform.as_deref(),
                    status: "failed",
                    fcm_message_id: None,
                    error_code: Some(&msg),
                    attempts: entry.attempts,
                },
            )
            .await;
            return;
        }
    };

    if matches!(outcome, DeliveryOutcome::AuthExpired) {
        state.fcm_oauth_cache.invalidate(db_id, entry.tenant_id);
        if let Ok(fresh) = state
            .fcm_oauth_cache
            .get_token(
                db_id,
                entry.tenant_id,
                &private_key_pem,
                &provider.private_key_id,
                &provider.client_email,
            )
            .await
            && let Ok(o) = client.send(&provider.project_id, &fresh, &req).await
        {
            outcome = o;
        }
    }

    match outcome {
        DeliveryOutcome::Sent { message_id } => {
            state.push_providers.record_ok(&provider_key, now_ms as i64);
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &delivery_update(&entry, platform.as_deref(), "sent", Some(&message_id), None),
            )
            .await;
        }
        DeliveryOutcome::InvalidToken { .. } => {
            if let (Some(user_id), Some(dev_id)) = (entry.user_id.as_deref(), device_id.as_deref())
            {
                let _ =
                    mark_device_invalidated(state, db_id, tenant_id, user_id, dev_id, now_ms).await;
            }
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &delivery_update(
                    &entry,
                    platform.as_deref(),
                    "unregistered",
                    None,
                    Some("UNREGISTERED"),
                ),
            )
            .await;
        }
        DeliveryOutcome::PermanentPayloadError { error_code, .. }
        | DeliveryOutcome::PermanentConfigError { error_code } => {
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &delivery_update(
                    &entry,
                    platform.as_deref(),
                    "failed",
                    None,
                    Some(&error_code),
                ),
            )
            .await;
        }
        DeliveryOutcome::AuthExpired => {
            let _ = upsert_delivery_status(
                state,
                db_id,
                tenant_id,
                &delivery_update(
                    &entry,
                    platform.as_deref(),
                    "failed",
                    None,
                    Some("AUTH_EXPIRED"),
                ),
            )
            .await;
            enqueue_dlq_entry(state, &provider_key, entry, "AUTH_EXPIRED".to_string());
        }
        DeliveryOutcome::Retryable {
            retry_after,
            error_code,
        } => {
            entry.attempts = entry.attempts.saturating_add(1);
            entry.error_code = error_code.clone();
            if entry.attempts >= MAX_RETRIES {
                let _ = upsert_delivery_status(
                    state,
                    db_id,
                    tenant_id,
                    &delivery_update(
                        &entry,
                        platform.as_deref(),
                        "failed",
                        None,
                        Some(&error_code),
                    ),
                )
                .await;
                if let Ok(mut dlq) = queues.dlq.lock() {
                    let _ = dlq.enqueue(entry);
                }
            } else {
                let delay = compute_retry_delay_ms(entry.attempts, retry_after);
                entry.next_attempt_at_ms = now_ms.saturating_add(delay);
                let _ = upsert_delivery_status(
                    state,
                    db_id,
                    tenant_id,
                    &delivery_update(
                        &entry,
                        platform.as_deref(),
                        "retrying",
                        None,
                        Some(&error_code),
                    ),
                )
                .await;
                if let Ok(mut q) = queues.retry_queue.lock() {
                    let _ = q.enqueue(entry);
                }
            }
        }
    }
}
