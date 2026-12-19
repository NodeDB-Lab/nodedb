// SPDX-License-Identifier: BUSL-1.1

//! Background retry execution for due [`PushQueueEntry`] items drained from
//! [`super::dlq::PushRetryQueue`].

use std::sync::Arc;

use super::dlq::PushQueueEntry;
use super::error::PushError;
use super::fcm_validate::{DEFAULT_TTL_SECS, DeliveryOutcome, FcmSendRequest, FcmTarget};
use super::secret::open_fcm_private_key;
use super::store_ops::{
    DeliveryStatusUpdate, fetch_active_devices_for_users, is_delivery_already_sent,
    mark_device_invalidated,
};
use super::types::PushProviderKey;
use super::worker::parse_priority;
use super::worker_retry_persist::{
    ack_remove_retry, delivery_update, fail_and_dlq, record_status_and_ack, retry_or_dlq,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

fn is_retryable_send_error(err: &PushError) -> bool {
    matches!(
        err,
        PushError::TokenExchange { .. } | PushError::Storage { .. }
    )
}

/// Process a single due retry entry popped from `PushRetryQueue`.
pub(super) async fn process_due_retry_entry(
    state: &Arc<SharedState>,
    entry: PushQueueEntry,
    now_ms: u64,
) {
    if state.push_queues.get().is_none() {
        return;
    }
    let entry_id = entry.entry_id;
    let db_id = DatabaseId::new(entry.database_id);
    let tenant_id = TenantId::new(entry.tenant_id);

    match is_delivery_already_sent(state, db_id, tenant_id, &entry.outbox_id, &entry.target_key)
        .await
    {
        Ok(true) => {
            ack_remove_retry(state, entry_id).await;
            return;
        }
        Ok(false) => {}
        Err(e) => {
            tracing::warn!(entry_id, error = %e, "push retry dedup check failed; leaving entry leased");
            return;
        }
    }

    let Some(provider) = state.push_providers.get_fcm(db_id, entry.tenant_id) else {
        record_status_and_ack(
            state,
            db_id,
            tenant_id,
            entry_id,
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

    let (target, device_id, rejected_token, platform) =
        if let Some(topic) = entry.target_key.strip_prefix("topic:") {
            (FcmTarget::Topic(topic.to_string()), None, None, None)
        } else if let Some(user_id) = &entry.user_id {
            let devices = match fetch_active_devices_for_users(
                state,
                db_id,
                tenant_id,
                std::slice::from_ref(user_id),
            )
            .await
            {
                Ok(devs) => devs,
                Err(e) => {
                    tracing::warn!(
                        entry_id,
                        error = %e,
                        "failed to fetch active push devices during retry"
                    );
                    retry_or_dlq(
                        state,
                        &provider_key,
                        entry,
                        None,
                        "DEVICE_LOOKUP_FAILED".to_string(),
                        None,
                        now_ms,
                    )
                    .await;
                    return;
                }
            };
            let Some(dev) = devices.into_iter().find(|d| {
                super::store_ops::device_doc_key(&d.user_id, &d.device_id) == entry.target_key
                    || d.device_id == entry.target_key
            }) else {
                record_status_and_ack(
                    state,
                    db_id,
                    tenant_id,
                    entry_id,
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
                FcmTarget::Token(dev.fcm_token.clone()),
                Some(dev.device_id),
                Some(dev.fcm_token),
                dev.platform,
            )
        } else {
            record_status_and_ack(
                state,
                db_id,
                tenant_id,
                entry_id,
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
        let msg = "ENCRYPTION_KEY_MISSING".to_string();
        state
            .push_providers
            .record_error(&provider_key, msg.clone());
        fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
        return;
    };
    let private_key_pem = match open_fcm_private_key(Some(kek), &provider) {
        Ok(pem) => pem,
        Err(err) => {
            let msg = err.to_string();
            state
                .push_providers
                .record_error(&provider_key, msg.clone());
            fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
            return;
        }
    };
    let client = match state.fcm_oauth_cache.fcm_client() {
        Ok(c) => c,
        Err(err) => {
            let msg = err.to_string();
            state
                .push_providers
                .record_error(&provider_key, msg.clone());
            fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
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
            let msg = err.to_string();
            state
                .push_providers
                .record_error(&provider_key, msg.clone());
            if is_retryable_send_error(&err) {
                retry_or_dlq(
                    state,
                    &provider_key,
                    entry,
                    platform.as_deref(),
                    msg,
                    None,
                    now_ms,
                )
                .await;
            } else {
                fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
            }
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
            if is_retryable_send_error(&err) {
                retry_or_dlq(
                    state,
                    &provider_key,
                    entry,
                    platform.as_deref(),
                    msg,
                    None,
                    now_ms,
                )
                .await;
            } else {
                record_status_and_ack(
                    state,
                    db_id,
                    tenant_id,
                    entry_id,
                    &delivery_update(&entry, platform.as_deref(), "failed", None, Some(&msg)),
                )
                .await;
            }
            return;
        }
    };

    if matches!(outcome, DeliveryOutcome::AuthExpired) {
        state.fcm_oauth_cache.invalidate(db_id, entry.tenant_id);
        let fresh = match state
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
                let msg = err.to_string();
                state
                    .push_providers
                    .record_error(&provider_key, msg.clone());
                if is_retryable_send_error(&err) {
                    retry_or_dlq(
                        state,
                        &provider_key,
                        entry,
                        platform.as_deref(),
                        msg,
                        None,
                        now_ms,
                    )
                    .await;
                } else {
                    fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
                }
                return;
            }
        };
        outcome = match client.send(&provider.project_id, &fresh, &req).await {
            Ok(o) => o,
            Err(err) => {
                let msg = err.to_string();
                state
                    .push_providers
                    .record_error(&provider_key, msg.clone());
                if is_retryable_send_error(&err) {
                    retry_or_dlq(
                        state,
                        &provider_key,
                        entry,
                        platform.as_deref(),
                        msg,
                        None,
                        now_ms,
                    )
                    .await;
                } else {
                    record_status_and_ack(
                        state,
                        db_id,
                        tenant_id,
                        entry_id,
                        &delivery_update(&entry, platform.as_deref(), "failed", None, Some(&msg)),
                    )
                    .await;
                }
                return;
            }
        };
    }

    match outcome {
        DeliveryOutcome::Sent { message_id } => {
            state.push_providers.record_ok(&provider_key, now_ms as i64);
            record_status_and_ack(
                state,
                db_id,
                tenant_id,
                entry_id,
                &delivery_update(&entry, platform.as_deref(), "sent", Some(&message_id), None),
            )
            .await;
        }
        DeliveryOutcome::InvalidToken { .. } => {
            if let (Some(user_id), Some(dev_id)) = (entry.user_id.as_deref(), device_id.as_deref())
                && let Err(e) = mark_device_invalidated(
                    state,
                    db_id,
                    tenant_id,
                    user_id,
                    dev_id,
                    rejected_token.as_deref(),
                    now_ms,
                )
                .await
            {
                tracing::warn!(
                    entry_id,
                    error = %e,
                    "failed to mark push device invalidated during retry; leaving entry leased"
                );
                return;
            }
            record_status_and_ack(
                state,
                db_id,
                tenant_id,
                entry_id,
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
        DeliveryOutcome::PermanentPayloadError { error_code, .. } => {
            record_status_and_ack(
                state,
                db_id,
                tenant_id,
                entry_id,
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
        DeliveryOutcome::PermanentConfigError { error_code } => {
            state
                .push_providers
                .record_error(&provider_key, error_code.clone());
            record_status_and_ack(
                state,
                db_id,
                tenant_id,
                entry_id,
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
            let msg = "AUTH_EXPIRED".to_string();
            state
                .push_providers
                .record_error(&provider_key, msg.clone());
            fail_and_dlq(state, &provider_key, entry, platform.as_deref(), msg).await;
        }
        DeliveryOutcome::Retryable {
            retry_after,
            error_code,
        } => {
            retry_or_dlq(
                state,
                &provider_key,
                entry,
                platform.as_deref(),
                error_code,
                retry_after,
                now_ms,
            )
            .await;
        }
    }
}
