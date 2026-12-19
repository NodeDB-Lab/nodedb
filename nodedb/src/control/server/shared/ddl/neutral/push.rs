// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DDL handlers for FCM push administration.
//!
//! Every statement requires superuser privilege. Raw service account private
//! keys and raw FCM device tokens are never logged or returned in query results.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection, TenantId, Value};
use serde_json::{Map, Value as JsonValue};

use crate::bridge::envelope::Status;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{DdlColType, ShapedRows};
use crate::control::server::shared::ddl::sync_dispatch::{SystemReason, SystemTask};
use crate::control::server::shared::session::deadline::StatementDeadline;
use crate::control::state::SharedState;
use crate::event::push::store_ops::dispatch_internal_sink;
use crate::event::push::{
    DeliveryOutcome, FCM_PROVIDER_NAME, FcmClient, FcmProviderView, FcmSendRequest, FcmTarget,
    PUSH_DELIVERIES_COLLECTION, PUSH_DEVICES_COLLECTION, PushPriority, PushProviderKey,
    ensure_push_collections, fetch_active_devices_for_users, now_unix_ms, open_fcm_private_key,
    parse_device_row, parse_service_account_json, seal_fcm_provider,
};

use super::super::result::{DdlError, DdlResult};
use super::push_parse::{
    TestPushTargetCmd, parse_create_push_provider, parse_drop_push_provider,
    parse_requeue_push_dlq, parse_show_push_deliveries, parse_show_push_devices, parse_test_push,
};

const SCAN_LIMIT: usize = 4_096;
const INTERNAL_TIMEOUT: Duration = Duration::from_secs(10);

fn require_superuser(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    action: &str,
) -> Result<(), DdlError> {
    if identity.is_superuser {
        return Ok(());
    }
    state.audit_record_with_db(
        AuditEvent::PermissionDenied,
        Some(identity.tenant_id),
        None,
        &identity.username,
        action,
    );
    Err(DdlError::new(
        "42501",
        format!("permission denied: {action} requires superuser"),
    ))
}

fn shaped_rows(spec: &[(&str, DdlColType)], raw: Vec<Vec<JsonValue>>) -> DdlResult {
    let columns: Vec<String> = spec.iter().map(|(name, _)| (*name).to_string()).collect();
    let types: Vec<DdlColType> = spec.iter().map(|(_, ty)| *ty).collect();
    let rows = raw
        .into_iter()
        .map(|vals| {
            let mut map = Map::with_capacity(columns.len());
            for (col, val) in columns.iter().zip(vals) {
                map.insert(col.clone(), val);
            }
            map
        })
        .collect();
    DdlResult::Rows(ShapedRows::from_json_rows(columns, types, rows))
}

const PROVIDER_COLS: &[(&str, DdlColType)] = &[
    ("provider", DdlColType::Text),
    ("project_id", DdlColType::Text),
    ("client_email", DdlColType::Text),
    ("private_key_id", DdlColType::Text),
    ("configured_at_ms", DdlColType::Text),
    ("last_ok_at_ms", DdlColType::Text),
    ("last_error", DdlColType::Text),
];

fn view_to_row(v: &FcmProviderView) -> Vec<JsonValue> {
    vec![
        JsonValue::String(v.provider.clone()),
        JsonValue::String(v.project_id.clone()),
        JsonValue::String(v.client_email.clone()),
        JsonValue::String(v.private_key_id.clone()),
        JsonValue::String(v.updated_at_ms.to_string()),
        v.last_ok_at_ms
            .map(|ms| JsonValue::String(ms.to_string()))
            .unwrap_or(JsonValue::Null),
        v.last_error
            .clone()
            .map(JsonValue::String)
            .unwrap_or(JsonValue::Null),
    ]
}

fn mask_token_suffix(token: &str) -> String {
    let chars: Vec<char> = token.chars().collect();
    let start = chars.len().saturating_sub(6);
    chars[start..].iter().collect()
}

fn decode_scan_objects(bytes: &[u8]) -> Vec<Value> {
    if bytes.is_empty() {
        return Vec::new();
    }
    if let Ok(rows) = zerompk::from_msgpack::<Vec<Value>>(bytes) {
        return rows;
    }
    if let Ok(Value::Array(rows)) = zerompk::from_msgpack::<Value>(bytes) {
        return rows;
    }
    if let Ok(row) = zerompk::from_msgpack::<Value>(bytes) {
        return vec![row];
    }
    Vec::new()
}

fn value_str(map: &HashMap<String, Value>, key: &str) -> Option<String> {
    match map.get(key) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Integer(i)) => Some(i.to_string()),
        _ => None,
    }
}

async fn scan_collection_objects(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection_name: &str,
) -> Result<Vec<Value>, DdlError> {
    let key = CollectionKey::from_qualified_str(database_id, collection_name)
        .map_err(|e| DdlError::internal(format!("push collection key: {e}")))?;
    let collection = QualifiedCollection::from_stored(database_id, collection_name.to_string())
        .map_err(|e| DdlError::internal(format!("push qualified collection: {e}")))?;
    let plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection,
        limit: SCAN_LIMIT,
        offset: 0,
        sort_keys: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        prefilter: None,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, StatementDeadline::after(INTERNAL_TIMEOUT))
        .await
        .map_err(|e| DdlError::internal(format!("scan {collection_name}: {e}")))?;
    if resp.status == Status::Ok {
        Ok(decode_scan_objects(resp.payload.as_bytes()))
    } else if resp.status == Status::NotFound {
        Ok(Vec::new())
    } else {
        Err(DdlError::internal(format!(
            "scan {collection_name} failed with status {:?}",
            resp.status
        )))
    }
}

pub(crate) async fn create_or_replace_provider(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "CREATE PUSH PROVIDER")?;
    let cmd = parse_create_push_provider(sql)?;
    if cmd.provider != FCM_PROVIDER_NAME {
        return Err(DdlError::new(
            "42601",
            format!(
                "unsupported push provider '{}'; only 'fcm' is supported",
                cmd.provider
            ),
        ));
    }
    let parsed = parse_service_account_json(cmd.service_account_json.as_bytes())
        .map_err(|e| DdlError::new("22023", e.to_string()))?;
    let sealed = seal_fcm_provider(
        state.remote_sources.credential_kek.as_deref(),
        database_id,
        identity.tenant_id.as_u64(),
        &parsed,
        now_unix_ms() as i64,
    )
    .map_err(|e| DdlError::new("55000", e.to_string()))?;
    let entry = CatalogEntry::PutPushProvider(Box::new(sealed.clone()));
    propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    ensure_push_collections(state, database_id, identity.tenant_id)
        .await
        .map_err(|e| DdlError::internal(format!("ensure push collections: {e}")))?;
    Ok(vec![shaped_rows(
        PROVIDER_COLS,
        vec![view_to_row(&sealed.to_view(Default::default()))],
    )])
}

pub(crate) async fn drop_provider(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "DROP PUSH PROVIDER")?;
    let provider = parse_drop_push_provider(sql)?;
    if provider != FCM_PROVIDER_NAME {
        return Err(DdlError::new(
            "42601",
            format!("unsupported push provider '{provider}'; only 'fcm' is supported"),
        ));
    }
    let entry = CatalogEntry::DeletePushProvider {
        database_id,
        tenant_id: identity.tenant_id.as_u64(),
        provider: FCM_PROVIDER_NAME.to_string(),
    };
    propose_catalog_entry_async(state, &entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    Ok(vec![DdlResult::Status {
        command: "DROP PUSH PROVIDER".to_string(),
        rows_affected: Some(1),
    }])
}

pub(crate) fn show_providers(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "SHOW PUSH PROVIDERS")?;
    let views = state
        .push_providers
        .list_views(database_id, identity.tenant_id.as_u64());
    Ok(vec![shaped_rows(
        PROVIDER_COLS,
        views.iter().map(view_to_row).collect(),
    )])
}

pub(crate) async fn show_devices(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "SHOW PUSH DEVICES")?;
    let cmd = parse_show_push_devices(sql)?;
    let objects = scan_collection_objects(
        state,
        database_id,
        identity.tenant_id,
        PUSH_DEVICES_COLLECTION,
    )
    .await?;
    const COLS: &[(&str, DdlColType)] = &[
        ("user_id", DdlColType::Text),
        ("device_id", DdlColType::Text),
        ("platform", DdlColType::Text),
        ("token_suffix", DdlColType::Text),
        ("updated_at", DdlColType::Text),
        ("invalidated_at", DdlColType::Text),
    ];
    let mut rows = Vec::new();
    for obj in objects {
        if rows.len() >= cmd.limit {
            break;
        }
        let Some(dev) = parse_device_row(&obj) else {
            continue;
        };
        if let Some(filter_user) = cmd.user_id.as_deref()
            && dev.user_id != filter_user
        {
            continue;
        }
        let (updated_at, invalidated_at) = match &obj {
            Value::Object(m) => (
                value_str(m, "updated_at_ms").unwrap_or_default(),
                value_str(m, "invalidated_at_ms")
                    .map(JsonValue::String)
                    .unwrap_or(JsonValue::Null),
            ),
            _ => (String::new(), JsonValue::Null),
        };
        rows.push(vec![
            JsonValue::String(dev.user_id),
            JsonValue::String(dev.device_id),
            JsonValue::String(dev.platform.unwrap_or_default()),
            JsonValue::String(mask_token_suffix(&dev.fcm_token)),
            JsonValue::String(updated_at),
            invalidated_at,
        ]);
    }
    Ok(vec![shaped_rows(COLS, rows)])
}

pub(crate) async fn show_deliveries(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "SHOW PUSH DELIVERIES")?;
    let cmd = parse_show_push_deliveries(sql)?;
    let objects = scan_collection_objects(
        state,
        database_id,
        identity.tenant_id,
        PUSH_DELIVERIES_COLLECTION,
    )
    .await?;
    const COLS: &[(&str, DdlColType)] = &[
        ("outbox_id", DdlColType::Text),
        ("target_key", DdlColType::Text),
        ("user_id", DdlColType::Text),
        ("platform", DdlColType::Text),
        ("status", DdlColType::Text),
        ("fcm_message_id", DdlColType::Text),
        ("error_code", DdlColType::Text),
        ("attempts", DdlColType::Int8),
        ("updated_at", DdlColType::Text),
    ];
    let mut rows = Vec::new();
    for obj in objects {
        if rows.len() >= cmd.limit {
            break;
        }
        let Value::Object(m) = obj else {
            continue;
        };
        let status = value_str(&m, "status").unwrap_or_default();
        if let Some(filter) = cmd.status.as_deref()
            && !status.eq_ignore_ascii_case(filter)
        {
            continue;
        }
        let attempts = value_str(&m, "attempts")
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0);
        rows.push(vec![
            JsonValue::String(value_str(&m, "outbox_id").unwrap_or_default()),
            JsonValue::String(value_str(&m, "target_key").unwrap_or_default()),
            value_str(&m, "user_id")
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
            value_str(&m, "platform")
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
            JsonValue::String(status),
            value_str(&m, "fcm_message_id")
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
            value_str(&m, "error_code")
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
            JsonValue::Number(attempts.into()),
            JsonValue::String(value_str(&m, "updated_at_ms").unwrap_or_default()),
        ]);
    }
    Ok(vec![shaped_rows(COLS, rows)])
}

pub(crate) async fn test_push_send(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "TEST PUSH")?;
    let cmd = parse_test_push(sql)?;
    let data: BTreeMap<String, String> = match cmd.data_json.as_deref() {
        Some(raw) if !raw.trim().is_empty() => sonic_rs::from_str(raw)
            .map_err(|e| DdlError::new("22023", format!("invalid DATA JSON: {e}")))?,
        _ => BTreeMap::new(),
    };
    let tokens = match cmd.target {
        TestPushTargetCmd::Token(tok) => vec![tok],
        TestPushTargetCmd::User(uid) => {
            fetch_active_devices_for_users(state, database_id, identity.tenant_id, &[uid])
                .await
                .map_err(|e| DdlError::internal(format!("fetch push devices: {e}")))?
                .into_iter()
                .map(|d| d.fcm_token)
                .collect()
        }
    };
    const COLS: &[(&str, DdlColType)] = &[
        ("status", DdlColType::Text),
        ("fcm_message_id", DdlColType::Text),
        ("error_code", DdlColType::Text),
    ];
    let Some(first_token) = tokens.into_iter().next() else {
        return Ok(vec![shaped_rows(
            COLS,
            vec![vec![
                JsonValue::String("no_devices".to_string()),
                JsonValue::Null,
                JsonValue::String("NO_ACTIVE_DEVICE".to_string()),
            ]],
        )]);
    };
    let tenant_id = identity.tenant_id.as_u64();
    let provider = state
        .push_providers
        .get_fcm(database_id, tenant_id)
        .ok_or_else(|| DdlError::new("55000", "FCM push provider is not configured"))?;
    let pem = open_fcm_private_key(state.remote_sources.credential_kek.as_deref(), &provider)
        .map_err(|e| DdlError::new("55000", e.to_string()))?;
    let access_token = state
        .fcm_oauth_cache
        .get_token(
            database_id,
            tenant_id,
            &pem,
            &provider.private_key_id,
            &provider.client_email,
        )
        .await
        .map_err(|e| DdlError::internal(format!("oauth2 token refresh failed: {e}")))?;
    let client = FcmClient::new(Arc::clone(state.remote_sources.egress()))
        .map_err(|e| DdlError::internal(format!("fcm client init failed: {e}")))?;
    let req = FcmSendRequest {
        target: FcmTarget::Token(first_token),
        title: cmd.title,
        body: cmd.body,
        data,
        image_url: None,
        click_action: None,
        priority: PushPriority::High,
        collapse_key: None,
        ttl_secs: None,
    };
    let outcome = client
        .send(&provider.project_id, &access_token, &req)
        .await
        .map_err(|e| DdlError::internal(format!("fcm send failed: {e}")))?;
    let key = PushProviderKey::fcm(database_id, tenant_id);
    let (status, msg_id, err_code) = match outcome {
        DeliveryOutcome::Sent { message_id } => {
            state.push_providers.record_ok(&key, now_unix_ms() as i64);
            ("sent", Some(message_id), None)
        }
        DeliveryOutcome::InvalidToken { error_code } => ("invalid_token", None, Some(error_code)),
        DeliveryOutcome::PermanentPayloadError { error_code, .. } => {
            ("payload_error", None, Some(error_code))
        }
        DeliveryOutcome::AuthExpired => ("auth_expired", None, Some("UNAUTHENTICATED".to_string())),
        DeliveryOutcome::PermanentConfigError { error_code } => {
            state.push_providers.record_error(&key, error_code.clone());
            ("config_error", None, Some(error_code))
        }
        DeliveryOutcome::Retryable { error_code, .. } => {
            ("retryable_error", None, Some(error_code))
        }
    };
    Ok(vec![shaped_rows(
        COLS,
        vec![vec![
            JsonValue::String(status.to_string()),
            msg_id.map(JsonValue::String).unwrap_or(JsonValue::Null),
            err_code.map(JsonValue::String).unwrap_or(JsonValue::Null),
        ]],
    )])
}

pub(crate) fn requeue_dlq(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    require_superuser(state, identity, "REQUEUE PUSH DLQ")?;
    let limit = parse_requeue_push_dlq(sql)?;
    let requeued = replay_dlq_entries(state, database_id, identity.tenant_id.as_u64(), limit)?;
    const COLS: &[(&str, DdlColType)] = &[("requeued", DdlColType::Int8)];
    Ok(vec![shaped_rows(
        COLS,
        vec![vec![JsonValue::Number((requeued as i64).into())]],
    )])
}

#[path = "push_dlq.rs"]
mod push_dlq;
pub(crate) use push_dlq::replay_dlq_entries;
