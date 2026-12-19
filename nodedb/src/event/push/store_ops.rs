// SPDX-License-Identifier: BUSL-1.1

//! System collection helpers for FCM push notifications.
//!
//! All internal writes issued by these helpers carry
//! [`EventSource::InternalSink`] so they never re-fire AFTER triggers,
//! `DEFINE EVENT` actions, DML auditing, CRDT sync packaging, CDC, or
//! materialized views.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_query::msgpack_scan::{array_header, map_header, skip_value};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::{CollectionKey, QualifiedCollection, Value};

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
const DEVICE_SCAN_PAGE_SIZE: usize = 4_096;

#[path = "store_ops_point.rs"]
mod store_ops_point;
#[path = "store_ops_provision.rs"]
mod store_ops_provision;
pub(crate) use store_ops_point::{internal_point_delete, internal_point_get, internal_point_put};
pub use store_ops_provision::{ensure_push_collections, ensure_push_outbox_stream};

/// Active device record read from `_push_devices`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushDeviceRow {
    pub device_id: String,
    pub user_id: String,
    pub fcm_token: String,
    pub platform: Option<String>,
    pub updated_at_ms: i64,
    pub invalidated_at_ms: Option<i64>,
}

/// Fields persisted into `_push_deliveries` on status upsert.
#[derive(Debug, Clone, Copy, Default)]
pub struct DeliveryStatusUpdate<'a> {
    pub outbox_id: &'a str,
    pub target_key: &'a str,
    pub user_id: Option<&'a str>,
    pub platform: Option<&'a str>,
    pub status: &'a str,
    pub fcm_message_id: Option<&'a str>,
    pub error_code: Option<&'a str>,
    pub attempts: u32,
}

/// Deterministic length-prefixed key for a device row in `_push_devices`.
pub fn device_doc_key(user_id: &str, device_id: &str) -> String {
    format!("{}:{}{}", user_id.len(), user_id, device_id)
}

/// Deterministic length-prefixed key for a delivery status row in `_push_deliveries`.
pub fn delivery_doc_key(outbox_id: &str, target_key: &str) -> String {
    format!("{}:{}{}", outbox_id.len(), outbox_id, target_key)
}

/// Current wall-clock time in Unix epoch milliseconds.
pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Build a `_push_deliveries` row payload for internal upsert.
pub fn build_delivery_status_doc(update: &DeliveryStatusUpdate<'_>, updated_at_ms: u64) -> Value {
    let mut map = HashMap::with_capacity(10);
    let doc_id = delivery_doc_key(update.outbox_id, update.target_key);
    let mut put = |k: &str, v: &str| {
        map.insert(k.to_string(), Value::String(v.to_string()));
    };
    put("id", &doc_id);
    put("outbox_id", update.outbox_id);
    put("target_key", update.target_key);
    if let Some(uid) = update.user_id {
        put("user_id", uid);
    }
    if let Some(plat) = update.platform {
        put("platform", plat);
    }
    put("status", update.status);
    if let Some(msg_id) = update.fcm_message_id {
        put("fcm_message_id", msg_id);
    }
    if let Some(code) = update.error_code {
        put("error_code", code);
    }
    map.insert(
        "attempts".to_string(),
        Value::Integer(i64::from(update.attempts)),
    );
    map.insert(
        "updated_at_ms".to_string(),
        Value::Integer(updated_at_ms as i64),
    );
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
    let updated_at_ms = match map.get("updated_at_ms") {
        Some(Value::Integer(ts)) => *ts,
        _ => 0,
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
        updated_at_ms,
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
    nodedb_types::json_msgpack::value_to_document_body(value).map_err(|e| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("{context}: {e}"),
        }
    })
}

fn decode_value(bytes: &[u8]) -> Option<Value> {
    if bytes.is_empty() {
        return None;
    }
    if map_header(bytes, 0).is_some() {
        nodedb_types::json_msgpack::value_from_msgpack(bytes).ok()
    } else {
        zerompk::from_msgpack::<Value>(bytes)
            .ok()
            .or_else(|| nodedb_types::json_msgpack::value_from_msgpack(bytes).ok())
    }
}

/// Encode a slice of [`ScanFilter`]s for `DocumentOp::Scan.filters`.
pub fn encode_scan_filters(filters: &[ScanFilter]) -> crate::Result<Vec<u8>> {
    if filters.is_empty() {
        return Ok(Vec::new());
    }
    let owned: Vec<ScanFilter> = filters.to_vec();
    zerompk::to_msgpack_vec(&owned).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("push scan filter: {e}"),
    })
}

/// Build a simple equality [`ScanFilter`].
pub fn eq_scan_filter(field: &str, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.to_string(),
        op: FilterOp::Eq,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

/// Decode zero or more concatenated msgpack row arrays (or a single bare map)
/// emitted by `DocumentOp::Scan` (`encode_raw_document_rows`).
///
/// Unwraps each row's `"data"` field from `{"id": ..., "data": <row>}` envelopes
/// when present, falling back to the top-level object otherwise.
pub fn decode_scan_rows(bytes: &[u8]) -> Vec<Value> {
    if bytes.is_empty() {
        return Vec::new();
    }
    let unwrap = |row: Value| match row {
        Value::Object(mut map)
            if map.len() == 2
                && matches!(map.get("id"), Some(Value::String(_)))
                && map.contains_key("data") =>
        {
            map.remove("data").unwrap_or(Value::Object(map))
        }
        other => other,
    };
    let mut out = Vec::new();
    if map_header(bytes, 0).is_some() {
        if let Some(end) = skip_value(bytes, 0)
            && end == bytes.len()
            && let Some(row) = decode_value(bytes)
        {
            out.push(unwrap(row));
        }
        return out;
    }
    let mut pos = 0;
    while pos < bytes.len() {
        let Some((count, mut at)) = array_header(bytes, pos) else {
            break;
        };
        for _ in 0..count {
            let Some(end) = skip_value(bytes, at) else {
                return out;
            };
            if let Some(slice) = bytes.get(at..end)
                && let Some(row) = decode_value(slice)
            {
                out.push(unwrap(row));
            }
            at = end;
        }
        pos = at;
    }
    out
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

/// Dispatch one filtered page scan on a push system collection.
/// Returns `Ok(None)` when the collection does not exist yet (`Status::NotFound`).
pub async fn scan_push_collection_page(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection_name: &str,
    filters: &[ScanFilter],
    offset: usize,
    limit: usize,
) -> crate::Result<Option<Vec<Value>>> {
    let key = push_collection_key(database_id, collection_name)?;
    let collection = push_qualified_collection(database_id, collection_name)?;
    let encoded_filters = encode_scan_filters(filters)?;
    let plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection,
        limit,
        offset,
        sort_keys: Vec::new(),
        filters: encoded_filters,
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
    match resp.status {
        Status::Ok => Ok(Some(decode_scan_rows(resp.payload.as_bytes()))),
        Status::NotFound => Ok(None),
        other => Err(crate::Error::Storage {
            engine: "push".into(),
            detail: format!("scan {collection_name} failed with status {other:?}"),
        }),
    }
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
    let user_filter = if let [single] = user_ids {
        eq_scan_filter("user_id", Value::String(single.clone()))
    } else {
        ScanFilter {
            field: "user_id".to_string(),
            op: FilterOp::In,
            value: Value::Array(user_ids.iter().cloned().map(Value::String).collect()),
            clauses: Vec::new(),
            expr: None,
        }
    };
    let filters = [
        user_filter,
        ScanFilter {
            field: "invalidated_at_ms".to_string(),
            op: FilterOp::IsNull,
            value: Value::Null,
            clauses: Vec::new(),
            expr: None,
        },
    ];
    let wanted: HashSet<&str> = user_ids.iter().map(String::as_str).collect();
    let mut out = Vec::new();
    let mut offset = 0usize;
    loop {
        let Some(page) = scan_push_collection_page(
            state,
            database_id,
            tenant_id,
            PUSH_DEVICES_COLLECTION,
            &filters,
            offset,
            DEVICE_SCAN_PAGE_SIZE,
        )
        .await?
        else {
            break;
        };
        let page_len = page.len();
        out.extend(page.iter().filter_map(parse_device_row).filter(|row| {
            wanted.contains(row.user_id.as_str()) && row.invalidated_at_ms.is_none()
        }));
        if page_len < DEVICE_SCAN_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(page_len);
    }
    Ok(out)
}

/// Mark a device row as invalidated (`invalidated_at_ms = now_ms`).
pub async fn mark_device_invalidated(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    user_id: &str,
    device_id: &str,
    now_ms: u64,
) -> crate::Result<()> {
    let doc_id = device_doc_key(user_id, device_id);
    let Some(mut doc) = internal_point_get(
        state,
        database_id,
        tenant_id,
        PUSH_DEVICES_COLLECTION,
        &doc_id,
    )
    .await?
    else {
        return Ok(());
    };
    if let Value::Object(map) = &mut doc {
        map.insert(
            "invalidated_at_ms".to_string(),
            Value::Integer(now_ms as i64),
        );
    }
    let encoded = encode_value(&doc, "mark_device_invalidated")?;
    internal_point_put(
        state,
        database_id,
        tenant_id,
        PUSH_DEVICES_COLLECTION,
        doc_id,
        encoded,
        "mark_device_invalidated",
    )
    .await
}

/// Upsert a delivery status record keyed by `(outbox_id, target_key)`.
pub async fn upsert_delivery_status(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    update: &DeliveryStatusUpdate<'_>,
) -> crate::Result<()> {
    let doc_id = delivery_doc_key(update.outbox_id, update.target_key);
    let doc = build_delivery_status_doc(update, now_unix_ms());
    let encoded = encode_value(&doc, "upsert_delivery_status")?;
    internal_point_put(
        state,
        database_id,
        tenant_id,
        PUSH_DELIVERIES_COLLECTION,
        doc_id,
        encoded,
        "upsert_delivery_status",
    )
    .await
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
    let Some(Value::Object(map)) = internal_point_get(
        state,
        database_id,
        tenant_id,
        PUSH_DELIVERIES_COLLECTION,
        &doc_id,
    )
    .await?
    else {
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

#[cfg(test)]
#[path = "store_ops_tests.rs"]
mod tests;
