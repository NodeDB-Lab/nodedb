// SPDX-License-Identifier: BUSL-1.1

//! Event Plane sink worker consuming `_push_outbox_stream` and dispatching
//! FCM push notifications with `sink_lease` fencing.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nodedb_types::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{debug, error, trace, warn};

use super::fcm_validate::DEFAULT_TTL_SECS;
use super::retention::{RETENTION_GC_INTERVAL, prune_expired_push_rows};
use super::secret::open_fcm_private_key;
use super::sink_dispatch::{DeferredEffects, LivePushDispatchSink, flush_effects, resolve_targets};
use super::store_ops::{
    PUSH_OUTBOX_STREAM, ensure_push_outbox_stream, is_delivery_already_sent, now_unix_ms,
};
use super::worker::{PushConcurrency, PushOutboxItem, dispatch_outbox_item, parse_priority};
use crate::control::state::SharedState;
use crate::event::cdc::sink_owner::{SinkFence, sink_lease};
use crate::types::{DatabaseId, TenantId};

/// Poll interval for the push outbox sink loop.
pub const SINK_POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Maximum CDC events consumed per sink cycle.
pub const SINK_BATCH_SIZE: usize = 64;

/// Internal consumer group name used by the push sink for a tenant.
pub fn push_consumer_group(tenant_id: u64) -> String {
    format!("_push:{tenant_id}")
}

/// Parsed `_push_outbox` document prior to device token resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedOutboxDoc {
    pub outbox_id: String,
    pub title: String,
    pub body: String,
    pub data: Vec<(String, String)>,
    pub image_url: Option<String>,
    pub click_action: Option<String>,
    pub ttl_secs: u32,
    pub priority: String,
    pub collapse_key: Option<String>,
    pub user_ids: Vec<String>,
    pub topic: Option<String>,
    pub token: Option<String>,
}

fn json_to_value(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Integer(i)
            } else if let Some(u) = n.as_u64() {
                Value::Integer(u.min(i64::MAX as u64) as i64)
            } else {
                Value::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        serde_json::Value::Array(arr) => Value::Array(arr.iter().map(json_to_value).collect()),
        serde_json::Value::Object(map) => {
            let mut out = HashMap::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), json_to_value(v));
            }
            Value::Object(out)
        }
    }
}

fn opt_string(map: &HashMap<String, Value>, key: &str) -> Option<String> {
    match map.get(key) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// Parse a `_push_outbox` row `Value::Object` into a [`ParsedOutboxDoc`].
/// Returns `None` for malformed rows or rows with no target.
pub fn parse_outbox_doc(val: &Value) -> Option<ParsedOutboxDoc> {
    let Value::Object(map) = val else {
        return None;
    };
    let outbox_id = opt_string(map, "id").or_else(|| opt_string(map, "outbox_id"))?;
    let title = opt_string(map, "title").unwrap_or_default();
    let body = opt_string(map, "body").unwrap_or_default();
    let mut data = Vec::new();
    if let Some(Value::Object(data_map)) = map.get("data") {
        for (k, v) in data_map {
            if let Value::String(s) = v {
                data.push((k.clone(), s.clone()));
            }
        }
        data.sort_by(|a, b| a.0.cmp(&b.0));
    }
    let image_url = opt_string(map, "image_url");
    let click_action = opt_string(map, "click_action");
    let ttl_secs = match map.get("ttl_secs") {
        Some(Value::Integer(n)) if *n > 0 => (*n as u64).min(u32::MAX as u64) as u32,
        _ => DEFAULT_TTL_SECS,
    };
    let priority = opt_string(map, "priority").unwrap_or_else(|| "high".to_string());
    let collapse_key = opt_string(map, "collapse_key");

    let mut user_ids = Vec::new();
    let mut topic = opt_string(map, "topic");
    let mut token = opt_string(map, "token");
    if let Some(kind) = opt_string(map, "target_kind")
        && let Some(Value::Array(values)) = map.get("target_values")
    {
        match kind.to_ascii_lowercase().as_str() {
            "user" | "users" => {
                for item in values {
                    if let Value::String(s) = item
                        && !s.is_empty()
                        && !user_ids.contains(s)
                    {
                        user_ids.push(s.clone());
                    }
                }
            }
            "topic" => {
                if topic.is_none() {
                    topic = values.iter().find_map(|item| match item {
                        Value::String(s) if !s.is_empty() => Some(s.clone()),
                        _ => None,
                    });
                }
            }
            "token" if token.is_none() => {
                token = values.iter().find_map(|item| match item {
                    Value::String(s) if !s.is_empty() => Some(s.clone()),
                    _ => None,
                });
            }
            _ => {}
        }
    }
    if let Some(uid) = opt_string(map, "user_id")
        && !user_ids.contains(&uid)
    {
        user_ids.push(uid);
    }
    if let Some(Value::Array(items)) = map.get("user_ids") {
        for item in items {
            if let Value::String(s) = item
                && !s.is_empty()
                && !user_ids.contains(s)
            {
                user_ids.push(s.clone());
            }
        }
    }

    if user_ids.is_empty() && topic.is_none() && token.is_none() {
        return None;
    }
    Some(ParsedOutboxDoc {
        outbox_id,
        title,
        body,
        data,
        image_url,
        click_action,
        ttl_secs,
        priority,
        collapse_key,
        user_ids,
        topic,
        token,
    })
}

async fn process_scope_batch(
    state: &Arc<SharedState>,
    concurrency: &PushConcurrency,
    database_id: DatabaseId,
    tenant_id: u64,
    shutdown: &watch::Receiver<bool>,
) -> bool {
    if state.push_queues.get().is_none() {
        return false;
    }
    let tid = TenantId::new(tenant_id);
    let Some(lease) = sink_lease(state, database_id, PUSH_OUTBOX_STREAM) else {
        return false;
    };
    let fence = SinkFence {
        state,
        database_id,
        stream_name: PUSH_OUTBOX_STREAM,
        lease,
    };
    let group_name = push_consumer_group(tenant_id);
    if (state
        .stream_registry
        .get(database_id, tenant_id, PUSH_OUTBOX_STREAM)
        .is_none()
        || state
            .group_registry
            .get(database_id, tenant_id, PUSH_OUTBOX_STREAM, &group_name)
            .is_none())
        && let Err(e) = ensure_push_outbox_stream(state, database_id, tid).await
    {
        warn!(error = %e, tenant_id, "failed to ensure _push_outbox_stream");
        return false;
    }
    let consume_params = crate::event::cdc::consume::ConsumeParams {
        database_id,
        tenant_id,
        stream_name: PUSH_OUTBOX_STREAM,
        group_name: &group_name,
        partition: None,
        limit: SINK_BATCH_SIZE,
    };
    let consume_result =
        match crate::event::cdc::consume::consume_for_sink(state, &consume_params).await {
            Ok(res) => res,
            Err(e) => {
                warn!(error = %e, tenant_id, "consume_for_sink failed for push outbox");
                return false;
            }
        };
    if consume_result.events.is_empty() {
        return true;
    }
    let Some(provider) = state.push_providers.get_fcm(database_id, tenant_id) else {
        return false;
    };
    let provider_key = super::types::PushProviderKey::fcm(database_id, tenant_id);
    let Some(kek) = state.remote_sources.credential_kek.as_deref() else {
        let msg = "push credential KEK is missing".to_string();
        error!(tenant_id, "{msg}");
        state.push_providers.record_error(&provider_key, msg);
        return false;
    };
    let private_key_pem = match open_fcm_private_key(Some(kek), &provider) {
        Ok(pem) => pem,
        Err(e) => {
            let msg = format!("failed to decrypt FCM private key: {e}");
            error!(tenant_id, error = %e, "failed to decrypt FCM private key");
            state.push_providers.record_error(&provider_key, msg);
            return false;
        }
    };
    let client = match state.fcm_oauth_cache.fcm_client() {
        Ok(c) => c,
        Err(e) => {
            let msg = format!("failed to initialize FCM client: {e}");
            error!(tenant_id, error = %e, "failed to initialize FCM client");
            state.push_providers.record_error(&provider_key, msg);
            return false;
        }
    };

    let mut processed = 0usize;
    let mut aborted = false;
    for event in &consume_result.events {
        if *shutdown.borrow() || !fence.holds() {
            aborted = true;
            break;
        }
        if !event.op.eq_ignore_ascii_case("INSERT") {
            processed += 1;
            continue;
        }
        let Some(new_json) = event.new_value.as_ref() else {
            processed += 1;
            continue;
        };
        let val = json_to_value(new_json);
        let Some(doc) = parse_outbox_doc(&val) else {
            processed += 1;
            continue;
        };
        let (targets, device_owners) = match resolve_targets(state, database_id, tid, &doc).await {
            Ok(res) => res,
            Err(e) => {
                warn!(error = %e, tenant_id, "failed to resolve push targets; stopping batch before offset commit");
                aborted = true;
                break;
            }
        };
        if targets.is_empty() {
            processed += 1;
            continue;
        }
        let mut already_sent = HashSet::new();
        let mut dedup_failed = false;
        for t in &targets {
            match is_delivery_already_sent(state, database_id, tid, &doc.outbox_id, &t.target_key)
                .await
            {
                Ok(true) => {
                    already_sent.insert((doc.outbox_id.clone(), t.target_key.clone()));
                }
                Ok(false) => {}
                Err(e) => {
                    warn!(error = %e, tenant_id, "failed to check push delivery dedup; stopping batch before offset commit");
                    dedup_failed = true;
                    break;
                }
            }
        }
        if dedup_failed {
            aborted = true;
            break;
        }
        let item = PushOutboxItem {
            database_id: database_id.as_u64(),
            tenant_id,
            outbox_id: doc.outbox_id,
            title: doc.title,
            body: doc.body,
            data: doc.data,
            image_url: doc.image_url,
            click_action: doc.click_action,
            ttl_secs: doc.ttl_secs,
            priority: parse_priority(&doc.priority),
            collapse_key: doc.collapse_key,
            targets,
        };
        let sink = LivePushDispatchSink {
            state: Arc::clone(state),
            project_id: provider.project_id.clone(),
            private_key_pem: zeroize::Zeroizing::new(private_key_pem.as_str().to_owned()),
            private_key_id: provider.private_key_id.clone(),
            client_email: provider.client_email.clone(),
            client: Arc::clone(&client),
            already_sent,
            effects: Mutex::new(DeferredEffects::default()),
        };
        if let Err(e) = dispatch_outbox_item(&item, &sink, concurrency).await {
            warn!(error = %e, tenant_id, "push outbox dispatch failed; stopping batch before offset commit");
            aborted = true;
            break;
        }
        let effects = match sink.effects.lock() {
            Ok(mut e) => std::mem::take(&mut *e),
            Err(_) => {
                warn!(
                    tenant_id,
                    "push dispatch effects lock poisoned; stopping batch before offset commit"
                );
                aborted = true;
                break;
            }
        };
        if let Err(e) = flush_effects(state, database_id, tenant_id, &device_owners, effects).await
        {
            warn!(error = %e, tenant_id, "failed to flush push dispatch effects; stopping batch before offset commit");
            aborted = true;
            break;
        }
        processed += 1;
    }

    let mut commit_ok = true;
    if processed > 0 && fence.holds() {
        let offsets = crate::event::cdc::consume::batch_tails(&consume_result.events[..processed])
            .into_iter()
            .map(|(partition_id, offset)| {
                crate::event::cdc::consumer_group::PartitionOffset::new(partition_id, offset)
            })
            .collect();
        if let Err(e) =
            crate::control::server::shared::ddl::neutral::consumer_group::commit::commit_group_offsets(
                state,
                database_id,
                tenant_id,
                PUSH_OUTBOX_STREAM,
                &group_name,
                offsets,
            )
            .await
        {
            commit_ok = false;
            warn!(error = %e.message, "failed to commit push sink offset");
        } else {
            trace!(tenant_id, processed, "committed push sink batch");
        }
    }
    !aborted && commit_ok && consume_result.events.len() < SINK_BATCH_SIZE
}

/// Spawn the Event Plane sink loop for `_push_outbox_stream` and periodic retention GC.
pub fn spawn_push_sink_loop(
    state: Arc<SharedState>,
    mut shutdown: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(SINK_POLL_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let first_gc_delay = Duration::from_secs(60);
        let mut next_gc_at: HashMap<(DatabaseId, u64), Instant> = HashMap::new();
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        debug!("push sink loop shutting down");
                        break;
                    }
                }
                _ = interval.tick() => {
                    let scopes = state.push_providers.list_scopes();
                    let active_scopes: HashSet<(DatabaseId, u64)> = scopes.iter().copied().collect();
                    next_gc_at.retain(|scope, _| active_scopes.contains(scope));
                    let Some(concurrency) = state
                        .push_queues
                        .get()
                        .map(|q| Arc::clone(&q.concurrency))
                    else {
                        continue;
                    };
                    for (database_id, tenant_id) in scopes {
                        if *shutdown.borrow() {
                            break;
                        }
                        let caught_up = process_scope_batch(
                            &state,
                            &concurrency,
                            database_id,
                            tenant_id,
                            &shutdown,
                        )
                        .await;
                        let now = Instant::now();
                        let scope = (database_id, tenant_id);
                        let due_at = *next_gc_at
                            .entry(scope)
                            .or_insert_with(|| now + first_gc_delay);
                        if now >= due_at
                            && caught_up
                            && sink_lease(&state, database_id, PUSH_OUTBOX_STREAM).is_some()
                        {
                            let now_ms = now_unix_ms();
                            match prune_expired_push_rows(
                                &state,
                                database_id,
                                tenant_id,
                                now_ms,
                                caught_up,
                            )
                            .await
                            {
                                Ok(res) => {
                                    let delay = if res.hit_cap {
                                        Duration::from_secs(30)
                                    } else {
                                        RETENTION_GC_INTERVAL
                                    };
                                    next_gc_at.insert(scope, Instant::now() + delay);
                                }
                                Err(e) => {
                                    warn!(error = %e, tenant_id, "push retention GC failed");
                                    next_gc_at
                                        .insert(scope, Instant::now() + Duration::from_secs(30));
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "sink_tests.rs"]
mod tests;
