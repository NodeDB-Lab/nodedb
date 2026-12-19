// SPDX-License-Identifier: BUSL-1.1

//! System collection helpers for FCM push notifications.
//!
//! All internal writes issued by these helpers carry
//! [`EventSource::InternalSink`] so they never re-fire AFTER triggers,
//! `DEFINE EVENT` actions, DML auditing, CRDT sync packaging, CDC, or
//! materialized views.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_physical::physical_plan::{
    DocumentOp, EnforcementOptions, PhysicalPlan, StorageMode, TextFieldSet, ValidTimeChange,
};
use nodedb_types::{CollectionKey, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

use crate::bridge::envelope::{Response, Status};
use crate::control::server::shared::ddl::sync_dispatch::{
    SystemReason, SystemTask, dispatch_system_response_with_source,
};
use crate::control::server::shared::session::deadline::StatementDeadline;
use crate::control::state::SharedState;
use crate::event::EventSource;
use crate::types::{DatabaseId, TenantId};

/// System collection holding registered device tokens.
pub const PUSH_DEVICES_COLLECTION: &str = "_push_devices";
/// System collection holding outbound push notification requests.
pub const PUSH_OUTBOX_COLLECTION: &str = "_push_outbox";
/// System collection holding per-`(outbox_id, target_key)` delivery statuses.
pub const PUSH_DELIVERIES_COLLECTION: &str = "_push_deliveries";
/// Internal change stream name attached to `_push_outbox`.
pub const PUSH_OUTBOX_STREAM: &str = "_push_outbox_stream";

const INTERNAL_DISPATCH_TIMEOUT: Duration = Duration::from_secs(10);
const DEVICE_SCAN_LIMIT: usize = 4_096;

/// Active device record read from `_push_devices`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushDeviceRow {
    pub device_id: String,
    pub user_id: String,
    pub fcm_token: String,
    pub platform: Option<String>,
    pub invalidated_at_ms: Option<i64>,
}

/// Deterministic key for a device row in `_push_devices`.
pub fn device_doc_key(user_id: &str, device_id: &str) -> String {
    format!("{user_id}\u{1}{device_id}")
}

/// Deterministic key for a delivery status row in `_push_deliveries`.
pub fn delivery_doc_key(outbox_id: &str, target_key: &str) -> String {
    format!("{outbox_id}\u{1}{target_key}")
}

/// Current wall-clock time in Unix epoch milliseconds.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Build a `_push_deliveries` row payload for internal upsert.
pub fn build_delivery_status_doc(
    outbox_id: &str,
    target_key: &str,
    status: &str,
    error_code: Option<&str>,
    updated_at_ms: u64,
) -> Value {
    let mut map = HashMap::with_capacity(6);
    map.insert(
        "id".to_string(),
        Value::String(delivery_doc_key(outbox_id, target_key)),
    );
    map.insert(
        "outbox_id".to_string(),
        Value::String(outbox_id.to_string()),
    );
    map.insert(
        "target_key".to_string(),
        Value::String(target_key.to_string()),
    );
    map.insert("status".to_string(), Value::String(status.to_string()));
    map.insert(
        "updated_at_ms".to_string(),
        Value::Integer(updated_at_ms as i64),
    );
    if let Some(code) = error_code {
        map.insert("error_code".to_string(), Value::String(code.to_string()));
    }
    Value::Object(map)
}

/// Parse a [`PushDeviceRow`] from a `nodedb_types::Value::Object`.
pub fn parse_device_row(val: &Value) -> Option<PushDeviceRow> {
    let Value::Object(map) = val else {
        return None;
    };
    let device_id = match map.get("device_id").or_else(|| map.get("id")) {
        Some(Value::String(s)) => s.clone(),
        _ => return None,
    };
    let user_id = match map.get("user_id") {
        Some(Value::String(s)) => s.clone(),
        _ => return None,
    };
    let fcm_token = match map.get("fcm_token") {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        _ => return None,
    };
    let platform = match map.get("platform") {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    };
    let invalidated_at_ms = match map
        .get("invalidated_at_ms")
        .or_else(|| map.get("invalidated_at"))
    {
        Some(Value::Integer(ts)) => Some(*ts),
        Some(Value::Null) | None => None,
        _ => None,
    };
    Some(PushDeviceRow {
        device_id,
        user_id,
        fcm_token,
        platform,
        invalidated_at_ms,
    })
}

fn internal_deadline() -> StatementDeadline {
    StatementDeadline::after(INTERNAL_DISPATCH_TIMEOUT)
}

fn push_collection_key(database_id: DatabaseId, name: &str) -> crate::Result<CollectionKey<'_>> {
    CollectionKey::from_qualified_str(database_id, name).map_err(Into::into)
}

fn push_qualified_collection(
    database_id: DatabaseId,
    name: &str,
) -> crate::Result<QualifiedCollection> {
    QualifiedCollection::from_stored(database_id, name.to_string()).map_err(Into::into)
}

fn encode_value(value: &Value, context: &str) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("{context}: {e}"),
    })
}

fn decode_value(bytes: &[u8]) -> Option<Value> {
    if bytes.is_empty() {
        return None;
    }
    zerompk::from_msgpack::<Value>(bytes).ok()
}

fn decode_scan_rows(bytes: &[u8]) -> Vec<Value> {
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

fn response_ok_or_err(resp: Response, op: &str) -> crate::Result<Response> {
    if resp.status == Status::Ok {
        Ok(resp)
    } else {
        Err(crate::Error::Storage {
            engine: "push".into(),
            detail: format!("{op} failed with status {:?}", resp.status),
        })
    }
}

/// Ensure `_push_devices`, `_push_outbox`, and `_push_deliveries` are
/// registered on the Data Plane for `(database_id, tenant_id)`.
pub async fn ensure_push_collections(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
) -> crate::Result<()> {
    for name in [
        PUSH_DEVICES_COLLECTION,
        PUSH_OUTBOX_COLLECTION,
        PUSH_DELIVERIES_COLLECTION,
    ] {
        let key = push_collection_key(database_id, name)?;
        let collection = push_qualified_collection(database_id, name)?;
        let plan = PhysicalPlan::Document(DocumentOp::Register {
            collection,
            indexes: Vec::new(),
            crdt_enabled: false,
            storage_mode: StorageMode::Schemaless,
            enforcement: Box::new(EnforcementOptions::default()),
            bitemporal: false,
            conflict_policy: None,
            timeseries: None,
            vector_primary: None,
            vector_fields: Vec::new(),
            declared_columns: Vec::new(),
            declared_key: Some("id".to_string()),
            text_fields: TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::ZERO,
            digest: 0,
            added_columns: Vec::new(),
            pending: None,
        });
        let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
        let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
        let _ = response_ok_or_err(resp, name)?;
    }
    Ok(())
}

/// Fetch active (`invalidated_at_ms IS NULL`) devices for the given `user_ids`.
pub async fn fetch_active_devices_for_users(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    user_ids: &[String],
) -> crate::Result<Vec<PushDeviceRow>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    let key = push_collection_key(database_id, PUSH_DEVICES_COLLECTION)?;
    let collection = push_qualified_collection(database_id, PUSH_DEVICES_COLLECTION)?;
    let plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection,
        limit: DEVICE_SCAN_LIMIT,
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
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    let resp = response_ok_or_err(resp, "fetch_active_devices_for_users")?;
    let wanted: HashSet<&str> = user_ids.iter().map(String::as_str).collect();
    let rows = decode_scan_rows(resp.payload.as_bytes());
    Ok(rows
        .iter()
        .filter_map(parse_device_row)
        .filter(|row| wanted.contains(row.user_id.as_str()) && row.invalidated_at_ms.is_none())
        .collect())
}

/// Mark a device row as invalidated (`invalidated_at_ms = now_ms`) so future
/// dispatches skip the unregistered token.
pub async fn mark_device_invalidated(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    user_id: &str,
    device_id: &str,
    now_ms: u64,
) -> crate::Result<()> {
    let doc_id = device_doc_key(user_id, device_id);
    let key = push_collection_key(database_id, PUSH_DEVICES_COLLECTION)?;
    let collection = push_qualified_collection(database_id, PUSH_DEVICES_COLLECTION)?;
    let get_plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: collection.clone(),
        document_id: doc_id.clone(),
        surrogate: None,
        pk_bytes: doc_id.as_bytes().to_vec(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    });
    let get_task = SystemTask::new(
        SystemReason::AdmittedContinuation,
        tenant_id,
        key.clone(),
        get_plan,
    );
    let get_resp = dispatch_internal_sink(state, get_task, internal_deadline()).await?;
    if get_resp.status != Status::Ok {
        return Ok(());
    }
    let Some(mut doc) = decode_value(get_resp.payload.as_bytes()) else {
        return Ok(());
    };
    if let Value::Object(ref mut map) = doc {
        map.insert(
            "invalidated_at_ms".to_string(),
            Value::Integer(now_ms as i64),
        );
    }
    let encoded = encode_value(&doc, "mark_device_invalidated")?;
    let put_plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection,
        document_id: doc_id.clone(),
        value: encoded,
        surrogate: Surrogate::ZERO,
        pk_bytes: doc_id.as_bytes().to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        valid_time: ValidTimeChange::default(),
        expected_version: None,
    });
    let put_task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, put_plan);
    let put_resp = dispatch_internal_sink(state, put_task, internal_deadline()).await?;
    let _ = response_ok_or_err(put_resp, "mark_device_invalidated")?;
    Ok(())
}

/// Upsert a delivery status record keyed by `(outbox_id, target_key)`.
pub async fn upsert_delivery_status(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    outbox_id: &str,
    target_key: &str,
    status: &str,
    error_code: Option<&str>,
) -> crate::Result<()> {
    let doc_id = delivery_doc_key(outbox_id, target_key);
    let doc = build_delivery_status_doc(outbox_id, target_key, status, error_code, now_unix_ms());
    let encoded = encode_value(&doc, "upsert_delivery_status")?;
    let key = push_collection_key(database_id, PUSH_DELIVERIES_COLLECTION)?;
    let collection = push_qualified_collection(database_id, PUSH_DELIVERIES_COLLECTION)?;
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection,
        document_id: doc_id.clone(),
        value: encoded,
        surrogate: Surrogate::ZERO,
        pk_bytes: doc_id.as_bytes().to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        valid_time: ValidTimeChange::default(),
        expected_version: None,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    let _ = response_ok_or_err(resp, "upsert_delivery_status")?;
    Ok(())
}

/// Check whether `(outbox_id, target_key)` is already recorded as `"sent"`.
pub async fn is_delivery_already_sent(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    outbox_id: &str,
    target_key: &str,
) -> crate::Result<bool> {
    let doc_id = delivery_doc_key(outbox_id, target_key);
    let key = push_collection_key(database_id, PUSH_DELIVERIES_COLLECTION)?;
    let collection = push_qualified_collection(database_id, PUSH_DELIVERIES_COLLECTION)?;
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection,
        document_id: doc_id.clone(),
        surrogate: None,
        pk_bytes: doc_id.as_bytes().to_vec(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    if resp.status != Status::Ok {
        return Ok(false);
    }
    let Some(Value::Object(map)) = decode_value(resp.payload.as_bytes()) else {
        return Ok(false);
    };
    Ok(matches!(map.get("status"), Some(Value::String(s)) if s == "sent"))
}

/// Dispatch an internal push sink `SystemTask` tagged with
/// [`EventSource::InternalSink`] so it suppresses triggers, audit, CRDT, and CDC.
pub(crate) async fn dispatch_internal_sink(
    state: &SharedState,
    task: SystemTask<'_>,
    deadline: StatementDeadline,
) -> crate::Result<Response> {
    dispatch_system_response_with_source(state, task, deadline, EventSource::InternalSink).await
}
