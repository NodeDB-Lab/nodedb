// SPDX-License-Identifier: BUSL-1.1

//! Live [`PushDispatchSink`] implementation and deferred effect flushing for
//! the push outbox Event Plane sink worker.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use super::dlq::PushQueueEntry;
use super::error::PushError;
use super::fcm::FcmClient;
use super::fcm_validate::{DeliveryOutcome, FcmSendRequest, FcmTarget};
use super::sink::ParsedOutboxDoc;
use super::store_ops::{
    DeliveryStatusUpdate, device_doc_key, fetch_active_devices_for_users, mark_device_invalidated,
    now_unix_ms, upsert_delivery_status,
};
use super::types::PushProviderKey;
use super::worker::{PushDispatchSink, ResolvedPushTarget};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

pub(super) struct OwnedStatusUpdate {
    outbox_id: String,
    target_key: String,
    user_id: Option<String>,
    platform: Option<String>,
    status: String,
    fcm_message_id: Option<String>,
    error_code: Option<String>,
    attempts: u32,
}

#[derive(Default)]
pub(super) struct DeferredEffects {
    statuses: Vec<OwnedStatusUpdate>,
    invalidated_devices: Vec<String>,
    retries: Vec<PushQueueEntry>,
    dlqs: Vec<PushQueueEntry>,
}

pub(super) struct LivePushDispatchSink {
    pub state: Arc<SharedState>,
    pub project_id: String,
    pub private_key_pem: zeroize::Zeroizing<String>,
    pub private_key_id: String,
    pub client_email: String,
    pub client: Arc<FcmClient>,
    pub already_sent: HashSet<(String, String)>,
    pub effects: Mutex<DeferredEffects>,
}

impl PushDispatchSink for LivePushDispatchSink {
    fn is_already_sent(&self, outbox_id: &str, target_key: &str) -> bool {
        self.already_sent
            .contains(&(outbox_id.to_string(), target_key.to_string()))
    }

    async fn get_oauth_token(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
    ) -> Result<String, PushError> {
        self.state
            .fcm_oauth_cache
            .get_token(
                database_id,
                tenant_id,
                &self.private_key_pem,
                &self.private_key_id,
                &self.client_email,
            )
            .await
            .map(|tok| tok.as_str().to_owned())
    }

    fn invalidate_oauth(&self, database_id: DatabaseId, tenant_id: u64) {
        self.state
            .fcm_oauth_cache
            .invalidate(database_id, tenant_id);
    }

    async fn send_fcm(
        &self,
        access_token: &str,
        req: &FcmSendRequest,
    ) -> Result<DeliveryOutcome, PushError> {
        self.client.send(&self.project_id, access_token, req).await
    }

    fn record_status(&self, update: &DeliveryStatusUpdate<'_>) {
        if let Ok(mut effects) = self.effects.lock() {
            effects.statuses.push(OwnedStatusUpdate {
                outbox_id: update.outbox_id.to_string(),
                target_key: update.target_key.to_string(),
                user_id: update.user_id.map(str::to_string),
                platform: update.platform.map(str::to_string),
                status: update.status.to_string(),
                fcm_message_id: update.fcm_message_id.map(str::to_string),
                error_code: update.error_code.map(str::to_string),
                attempts: update.attempts,
            });
        }
    }

    fn record_provider_ok(&self, database_id: DatabaseId, tenant_id: u64, at_ms: i64) {
        self.state
            .push_providers
            .record_ok(&PushProviderKey::fcm(database_id, tenant_id), at_ms);
    }

    fn record_provider_error(&self, database_id: DatabaseId, tenant_id: u64, error: String) {
        self.state
            .push_providers
            .record_error(&PushProviderKey::fcm(database_id, tenant_id), error);
    }

    fn invalidate_device(&self, device_id: &str) {
        if let Ok(mut effects) = self.effects.lock() {
            effects.invalidated_devices.push(device_id.to_string());
        }
    }

    fn enqueue_retry(&self, entry: PushQueueEntry) {
        if let Ok(mut effects) = self.effects.lock() {
            effects.retries.push(entry);
        }
    }

    fn enqueue_dlq(&self, entry: PushQueueEntry) {
        if let Ok(mut effects) = self.effects.lock() {
            effects.dlqs.push(entry);
        }
    }
}

fn raw_token_target_key(token: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(token.as_bytes());
    let mut arr = [0u8; 8];
    arr.copy_from_slice(&digest[..8]);
    format!("raw:{:016x}", u64::from_be_bytes(arr))
}

pub(super) async fn flush_effects(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    device_owners: &HashMap<String, (String, String, String)>,
    effects: DeferredEffects,
) -> Result<(), PushError> {
    let tid = TenantId::new(tenant_id);
    let now_ms = now_unix_ms();
    for dev_key in effects.invalidated_devices {
        if let Some((uid, dev_id, rejected_token)) = device_owners.get(&dev_key) {
            mark_device_invalidated(
                state,
                database_id,
                tid,
                uid,
                dev_id,
                Some(rejected_token.as_str()),
                now_ms,
            )
            .await
            .map_err(|e| PushError::Storage {
                detail: format!("mark_device_invalidated failed: {e}"),
            })?;
        }
    }
    for s in effects.statuses {
        upsert_delivery_status(
            state,
            database_id,
            tid,
            &DeliveryStatusUpdate {
                outbox_id: &s.outbox_id,
                target_key: &s.target_key,
                user_id: s.user_id.as_deref(),
                platform: s.platform.as_deref(),
                status: &s.status,
                fcm_message_id: s.fcm_message_id.as_deref(),
                error_code: s.error_code.as_deref(),
                attempts: s.attempts,
            },
        )
        .await
        .map_err(|e| PushError::Storage {
            detail: format!("upsert_delivery_status failed: {e}"),
        })?;
    }
    if !effects.retries.is_empty() || !effects.dlqs.is_empty() {
        let Some(queues) = state.push_queues.get().cloned() else {
            return Err(PushError::Storage {
                detail: "durable push queues unavailable".to_string(),
            });
        };
        let retries = effects.retries;
        let dlqs = effects.dlqs;
        tokio::task::spawn_blocking(move || -> Result<(), PushError> {
            if !retries.is_empty() {
                let mut q = queues.retry_queue.lock().map_err(|_| PushError::Storage {
                    detail: "push retry queue lock poisoned".to_string(),
                })?;
                q.enqueue_batch(retries).map_err(|e| PushError::Storage {
                    detail: format!("push retry enqueue_batch failed: {e}"),
                })?;
            }
            if !dlqs.is_empty() {
                let mut dlq = queues.dlq.lock().map_err(|_| PushError::Storage {
                    detail: "push dlq lock poisoned".to_string(),
                })?;
                dlq.enqueue_batch(dlqs).map_err(|e| PushError::Storage {
                    detail: format!("push dlq enqueue_batch failed: {e}"),
                })?;
            }
            Ok(())
        })
        .await
        .map_err(|e| PushError::Storage {
            detail: format!("push queue flush task failed: {e}"),
        })??;
    }
    Ok(())
}

pub(super) async fn resolve_targets(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    doc: &ParsedOutboxDoc,
) -> Result<
    (
        Vec<ResolvedPushTarget>,
        HashMap<String, (String, String, String)>,
    ),
    PushError,
> {
    let mut targets = Vec::new();
    let mut device_owners = HashMap::new();
    if let Some(topic) = &doc.topic {
        targets.push(ResolvedPushTarget {
            target_key: format!("topic:{topic}"),
            user_id: None,
            device_id: None,
            platform: None,
            target: FcmTarget::Topic(topic.clone()),
        });
    }
    if let Some(token) = &doc.token {
        targets.push(ResolvedPushTarget {
            target_key: raw_token_target_key(token),
            user_id: doc.user_ids.first().cloned(),
            device_id: None,
            platform: None,
            target: FcmTarget::Token(token.clone()),
        });
    }
    if !doc.user_ids.is_empty() {
        let devices = fetch_active_devices_for_users(state, database_id, tenant_id, &doc.user_ids)
            .await
            .map_err(|e| PushError::Storage {
                detail: e.to_string(),
            })?;
        for dev in devices {
            let key = device_doc_key(&dev.user_id, &dev.device_id);
            device_owners.insert(
                key.clone(),
                (
                    dev.user_id.clone(),
                    dev.device_id.clone(),
                    dev.fcm_token.clone(),
                ),
            );
            targets.push(ResolvedPushTarget {
                target_key: key.clone(),
                user_id: Some(dev.user_id),
                device_id: Some(key),
                platform: dev.platform,
                target: FcmTarget::Token(dev.fcm_token),
            });
        }
    }
    Ok((targets, device_owners))
}
