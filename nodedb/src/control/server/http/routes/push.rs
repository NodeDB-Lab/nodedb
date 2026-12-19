// SPDX-License-Identifier: BUSL-1.1

//! HTTP endpoints for FCM device registration and push provider administration.
//!
//! Device endpoints authenticate the caller via JWT/bearer token and bind all
//! operations to the canonical `$auth.id` principal (`identity.username`).
//! Admin endpoints require `is_superuser()`.
//!
//! Raw `fcm_token` values and service account private keys are never logged or
//! echoed in error messages.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::extract::{ConnectInfo, Path, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ValidTimeChange};
use nodedb_types::{CollectionKey, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

use crate::bridge::envelope::Status;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::push::replay_dlq_entries;
use crate::control::server::shared::ddl::sync_dispatch::{SystemReason, SystemTask};
use crate::control::server::shared::session::deadline::StatementDeadline;
use crate::event::push::store_ops::dispatch_internal_sink;
use crate::event::push::{
    DeliveryOutcome, FCM_PROVIDER_NAME, FcmClient, FcmSendRequest, FcmTarget,
    PUSH_DEVICES_COLLECTION, PushPriority, PushProviderKey, device_doc_key,
    ensure_push_collections, fetch_active_devices_for_users, mark_device_invalidated, now_unix_ms,
    open_fcm_private_key, parse_service_account_json, seal_fcm_provider,
};

use super::super::admission::identity_database;
use super::super::auth::{ApiError, AppState, resolve_auth};
use super::super::transport::ClientTransport;
#[path = "push_types.rs"]
mod push_types;
pub use push_types::*;

const DEFAULT_REPLAY_LIMIT: usize = 100;
const MAX_REPLAY_LIMIT: usize = 1000;
const INTERNAL_TIMEOUT: Duration = Duration::from_secs(10);

fn require_superuser(identity: &AuthenticatedIdentity) -> Result<(), ApiError> {
    if identity.is_superuser() {
        Ok(())
    } else {
        Err(ApiError::Forbidden("superuser role required".into()))
    }
}

/// `POST /v1/push/devices` — Register or update a push device for `$auth.id`.
pub async fn register_device(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
    Json(req): Json<RegisterDeviceRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    validate_register_device(&req)?;

    let database_id = identity_database(&identity);
    let tenant_id = identity.tenant_id;
    let user_id = identity.username.clone();
    let device_id = req.device_id.trim().to_string();

    ensure_push_collections(&state.shared, database_id, tenant_id)
        .await
        .map_err(|e| ApiError::Internal(format!("ensure push collections: {e}")))?;

    // Invalidate any older device_id of the SAME user_id sharing this fcm_token.
    // Never cross-user.
    let existing = fetch_active_devices_for_users(
        &state.shared,
        database_id,
        tenant_id,
        std::slice::from_ref(&user_id),
    )
    .await
    .map_err(|e| ApiError::Internal(format!("fetch push devices: {e}")))?;

    let now_ms = now_unix_ms();
    for dev in existing {
        if dev.user_id == user_id && dev.device_id != device_id && dev.fcm_token == req.fcm_token {
            mark_device_invalidated(
                &state.shared,
                database_id,
                tenant_id,
                &user_id,
                &dev.device_id,
                now_ms,
            )
            .await
            .map_err(|e| ApiError::Internal(format!("invalidate stale device: {e}")))?;
        }
    }

    let doc_key = device_doc_key(&user_id, &device_id);
    let mut map = HashMap::new();
    map.insert("id".to_string(), Value::String(doc_key.clone()));
    map.insert("user_id".to_string(), Value::String(user_id));
    map.insert("device_id".to_string(), Value::String(device_id.clone()));
    map.insert("fcm_token".to_string(), Value::String(req.fcm_token));
    map.insert("platform".to_string(), Value::String(req.platform));
    map.insert(
        "topics".to_string(),
        Value::Array(req.topics.into_iter().map(Value::String).collect()),
    );
    if let Some(ver) = req.app_version {
        map.insert("app_version".to_string(), Value::String(ver));
    }
    map.insert("updated_at_ms".to_string(), Value::Integer(now_ms as i64));
    map.insert("invalidated_at_ms".to_string(), Value::Null);

    let encoded = zerompk::to_msgpack_vec(&Value::Object(map))
        .map_err(|e| ApiError::Internal(format!("encode device doc: {e}")))?;
    let key = CollectionKey::from_qualified_str(database_id, PUSH_DEVICES_COLLECTION)
        .map_err(|e| ApiError::Internal(format!("push collection key: {e}")))?;
    let collection =
        QualifiedCollection::from_stored(database_id, PUSH_DEVICES_COLLECTION.to_string())
            .map_err(|e| ApiError::Internal(format!("push qualified collection: {e}")))?;
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection,
        document_id: doc_key.clone(),
        value: encoded,
        surrogate: Surrogate::ZERO,
        pk_bytes: doc_key.into_bytes(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        valid_time: ValidTimeChange::default(),
        expected_version: None,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(
        &state.shared,
        task,
        StatementDeadline::after(INTERNAL_TIMEOUT),
    )
    .await
    .map_err(|e| ApiError::Internal(format!("upsert push device: {e}")))?;
    if resp.status != Status::Ok {
        return Err(ApiError::Internal(format!(
            "upsert push device failed with status {:?}",
            resp.status
        )));
    }

    Ok(Json(RegisterDeviceResponse {
        device_id,
        updated_at_ms: now_ms,
    }))
}

/// `DELETE /v1/push/devices/{device_id}` — Remove a push device for `$auth.id`.
pub async fn delete_device(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
    Path(device_id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    let trimmed = device_id.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_DEVICE_ID_LEN {
        return Err(ApiError::BadRequest(format!(
            "device_id length must be 1..={MAX_DEVICE_ID_LEN}"
        )));
    }
    let database_id = identity_database(&identity);
    let tenant_id = identity.tenant_id;
    let doc_key = device_doc_key(&identity.username, trimmed);
    let key = CollectionKey::from_qualified_str(database_id, PUSH_DEVICES_COLLECTION)
        .map_err(|e| ApiError::Internal(format!("push collection key: {e}")))?;
    let collection =
        QualifiedCollection::from_stored(database_id, PUSH_DEVICES_COLLECTION.to_string())
            .map_err(|e| ApiError::Internal(format!("push qualified collection: {e}")))?;
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection,
        document_id: doc_key.clone(),
        surrogate: None,
        pk_bytes: doc_key.into_bytes(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(
        &state.shared,
        task,
        StatementDeadline::after(INTERNAL_TIMEOUT),
    )
    .await
    .map_err(|e| ApiError::Internal(format!("delete push device: {e}")))?;
    let deleted = match resp.status {
        Status::Ok => true,
        Status::NotFound => false,
        other => {
            return Err(ApiError::Internal(format!(
                "delete push device failed with status {other:?}"
            )));
        }
    };
    Ok(Json(DeleteDeviceResponse { deleted }))
}

/// `GET /v1/admin/push/fcm` — Inspect FCM provider configuration (no secrets).
pub async fn get_fcm_provider(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    require_superuser(&identity)?;
    let database_id = identity_database(&identity);
    let view = state
        .shared
        .push_providers
        .list_views(database_id, identity.tenant_id.as_u64())
        .into_iter()
        .find(|v| v.provider.eq_ignore_ascii_case(FCM_PROVIDER_NAME));
    Ok(Json(FcmProviderStatusResponse {
        configured: view.is_some(),
        provider: view,
    }))
}

/// `PUT /v1/admin/push/fcm` — Configure or rotate the FCM service account.
pub async fn put_fcm_provider(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
    Json(req): Json<PutFcmProviderRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    require_superuser(&identity)?;
    let database_id = identity_database(&identity);
    let parsed = parse_service_account_json(req.service_account_json.as_bytes())
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    let sealed = seal_fcm_provider(
        state.shared.remote_sources.credential_kek.as_deref(),
        database_id,
        identity.tenant_id.as_u64(),
        &parsed,
        now_unix_ms() as i64,
    )
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    let entry = CatalogEntry::PutPushProvider(Box::new(sealed.clone()));
    propose_catalog_entry_async(&state.shared, &entry)
        .await
        .map_err(ApiError::from)?;
    ensure_push_collections(&state.shared, database_id, identity.tenant_id)
        .await
        .map_err(|e| ApiError::Internal(format!("ensure push collections: {e}")))?;
    Ok(Json(sealed.to_view(Default::default())))
}

/// `DELETE /v1/admin/push/fcm` — Remove the FCM provider configuration.
pub async fn delete_fcm_provider(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    require_superuser(&identity)?;
    let database_id = identity_database(&identity);
    let entry = CatalogEntry::DeletePushProvider {
        database_id,
        tenant_id: identity.tenant_id.as_u64(),
        provider: FCM_PROVIDER_NAME.to_string(),
    };
    propose_catalog_entry_async(&state.shared, &entry)
        .await
        .map_err(ApiError::from)?;
    Ok(Json(DeleteFcmProviderResponse { deleted: true }))
}

/// `POST /v1/admin/push/test` — Send a single test notification via FCM.
pub async fn test_push(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
    Json(req): Json<AdminTestPushRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    require_superuser(&identity)?;
    let database_id = identity_database(&identity);
    let tenant_id = identity.tenant_id;

    let token = if let Some(tok) = req.token.as_deref().filter(|s| !s.trim().is_empty()) {
        tok.to_string()
    } else if let Some(uid) = req.user_id.as_deref().filter(|s| !s.trim().is_empty()) {
        let devs = fetch_active_devices_for_users(
            &state.shared,
            database_id,
            tenant_id,
            &[uid.trim().to_string()],
        )
        .await
        .map_err(|e| ApiError::Internal(format!("fetch push devices: {e}")))?;
        let Some(dev) = devs.into_iter().next() else {
            return Ok(Json(AdminTestPushResponse {
                status: "no_devices".to_string(),
                fcm_message_id: None,
                error_code: Some("NO_ACTIVE_DEVICE".to_string()),
            }));
        };
        dev.fcm_token
    } else {
        return Err(ApiError::BadRequest(
            "either 'user_id' or 'token' must be provided".into(),
        ));
    };

    let provider = state
        .shared
        .push_providers
        .get_fcm(database_id, tenant_id.as_u64())
        .ok_or_else(|| ApiError::BadRequest("FCM push provider is not configured".into()))?;
    let pem = open_fcm_private_key(
        state.shared.remote_sources.credential_kek.as_deref(),
        &provider,
    )
    .map_err(|e| ApiError::Internal(e.to_string()))?;
    let access_token = state
        .shared
        .fcm_oauth_cache
        .get_token(
            database_id,
            tenant_id.as_u64(),
            &pem,
            &provider.private_key_id,
            &provider.client_email,
        )
        .await
        .map_err(|e| ApiError::Internal(format!("oauth2 token refresh failed: {e}")))?;
    let client = FcmClient::new(Arc::clone(state.shared.remote_sources.egress()))
        .map_err(|e| ApiError::Internal(format!("fcm client init failed: {e}")))?;
    let send_req = FcmSendRequest {
        target: FcmTarget::Token(token),
        title: req.title,
        body: req.body,
        data: req.data,
        image_url: None,
        click_action: None,
        priority: PushPriority::High,
        collapse_key: None,
        ttl_secs: None,
    };
    let outcome = client
        .send(&provider.project_id, &access_token, &send_req)
        .await
        .map_err(|e| ApiError::Internal(format!("fcm send failed: {e}")))?;
    let key = PushProviderKey::fcm(database_id, tenant_id.as_u64());
    let (status, fcm_message_id, error_code) = match outcome {
        DeliveryOutcome::Sent { message_id } => {
            state
                .shared
                .push_providers
                .record_ok(&key, now_unix_ms() as i64);
            ("sent", Some(message_id), None)
        }
        DeliveryOutcome::InvalidToken { error_code } => ("invalid_token", None, Some(error_code)),
        DeliveryOutcome::PermanentPayloadError { error_code, .. } => {
            ("payload_error", None, Some(error_code))
        }
        DeliveryOutcome::AuthExpired => ("auth_expired", None, Some("UNAUTHENTICATED".to_string())),
        DeliveryOutcome::PermanentConfigError { error_code } => {
            state
                .shared
                .push_providers
                .record_error(&key, error_code.clone());
            ("config_error", None, Some(error_code))
        }
        DeliveryOutcome::Retryable { error_code, .. } => {
            ("retryable_error", None, Some(error_code))
        }
    };
    Ok(Json(AdminTestPushResponse {
        status: status.to_string(),
        fcm_message_id,
        error_code,
    }))
}

/// `POST /v1/admin/push/dlq/replay` — Re-enqueue unresolved push DLQ entries.
pub async fn replay_dlq(
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    transport: ClientTransport,
    State(state): State<AppState>,
    body: Option<Json<ReplayDlqRequest>>,
) -> Result<impl IntoResponse, ApiError> {
    let (identity, _auth_ctx) =
        resolve_auth(&headers, &state, &peer.to_string(), transport.security()).await?;
    require_superuser(&identity)?;
    let limit = body
        .and_then(|Json(r)| r.limit)
        .unwrap_or(DEFAULT_REPLAY_LIMIT)
        .clamp(1, MAX_REPLAY_LIMIT);
    let database_id = identity_database(&identity);
    let replayed = replay_dlq_entries(
        &state.shared,
        database_id,
        identity.tenant_id.as_u64(),
        limit,
    )
    .map_err(|e| ApiError::Internal(e.message))?;
    Ok(Json(ReplayDlqResponse { replayed }))
}

#[cfg(test)]
#[path = "push_tests.rs"]
mod tests;
