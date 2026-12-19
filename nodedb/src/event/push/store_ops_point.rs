// SPDX-License-Identifier: BUSL-1.1

//! Surrogate-bound point operations (`PointGet`, `PointPut`, `PointDelete`)
//! for push system collections, tagged with [`EventSource::InternalSink`].

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ValidTimeChange};
use nodedb_types::{RlsWriteCheck, Value};

use crate::bridge::envelope::Status;
use crate::control::server::shared::ddl::sync_dispatch::{SystemReason, SystemTask};
use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
use crate::control::server::surrogate_exchange::{
    assign_surrogate_routed, lookup_surrogate_routed,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

use super::{
    PUSH_DEVICES_COLLECTION, decode_value, device_doc_key, dispatch_internal_sink, encode_value,
    internal_deadline, push_collection_key, push_qualified_collection, response_ok_or_err,
};

/// Resolve the existing surrogate for `(collection_name, doc_id)` and fetch
/// the document. Returns `Ok(None)` when no surrogate or row exists.
pub(crate) async fn internal_point_get(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection_name: &str,
    doc_id: &str,
) -> crate::Result<Option<Value>> {
    let key = push_collection_key(database_id, collection_name)?;
    let Some(surrogate) =
        lookup_surrogate_routed(state, key, tenant_id, doc_id.as_bytes(), TraceId::ZERO).await?
    else {
        return Ok(None);
    };
    let collection = push_qualified_collection(database_id, collection_name)?;
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection,
        document_id: doc_id.to_string(),
        surrogate: Some(surrogate),
        pk_bytes: doc_id.as_bytes().to_vec(),
        rls_filters: Vec::new(),
        system_time: Default::default(),
        valid_at_ms: None,
        include_version: false,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    Ok((resp.status == Status::Ok)
        .then(|| decode_value(resp.payload.as_bytes()))
        .flatten())
}

/// Bind a stable surrogate for `(collection_name, doc_id)` via the home vShard
/// and write `value` through `EventSource::InternalSink`.
pub(crate) async fn internal_point_put(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection_name: &str,
    doc_id: String,
    value: Vec<u8>,
    op: &str,
) -> crate::Result<()> {
    let key = push_collection_key(database_id, collection_name)?;
    let pk_bytes = doc_id.as_bytes().to_vec();
    let surrogate =
        assign_surrogate_routed(state, key, tenant_id, &pk_bytes, TraceId::ZERO).await?;
    let collection = push_qualified_collection(database_id, collection_name)?;
    let plan = PhysicalPlan::Document(DocumentOp::PointPut {
        collection,
        document_id: doc_id,
        value,
        surrogate,
        pk_bytes,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        valid_time: ValidTimeChange::default(),
        expected_version: None,
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    if resp.status == Status::NotFound {
        state
            .push_providers
            .evict_provisioned_scope(database_id, tenant_id.as_u64());
    }
    let _ = response_ok_or_err(resp, op)?;
    Ok(())
}

/// Look up the surrogate for `(collection_name, doc_id)` and delete the row
/// if bound. Returns `Ok(true)` only when the Data Plane reports a removed row.
pub(crate) async fn internal_point_delete(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection_name: &str,
    doc_id: &str,
    op: &str,
) -> crate::Result<bool> {
    let key = push_collection_key(database_id, collection_name)?;
    let Some(surrogate) =
        lookup_surrogate_routed(state, key, tenant_id, doc_id.as_bytes(), TraceId::ZERO).await?
    else {
        return Ok(false);
    };
    let collection = push_qualified_collection(database_id, collection_name)?;
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection,
        document_id: doc_id.to_string(),
        surrogate: Some(surrogate),
        pk_bytes: doc_id.as_bytes().to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    let task = SystemTask::new(SystemReason::AdmittedContinuation, tenant_id, key, plan);
    let resp = dispatch_internal_sink(state, task, internal_deadline()).await?;
    match resp.status {
        Status::Ok => Ok(extract_affected_count(resp.payload.as_bytes()).unwrap_or(0) > 0),
        Status::NotFound => Ok(false),
        other => Err(crate::Error::Storage {
            engine: "push".into(),
            detail: format!("{op} failed with status {other:?}"),
        }),
    }
}

/// Mark a device row as invalidated (`invalidated_at_ms = now_ms`).
///
/// Acquires `user_registration_lock` for `(database_id, tenant_id, user_id)`
/// before delegating to [`mark_device_invalidated_unlocked`].
pub async fn mark_device_invalidated(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    user_id: &str,
    device_id: &str,
    expected_token: Option<&str>,
    now_ms: u64,
) -> crate::Result<bool> {
    let reg_lock =
        state
            .push_providers
            .user_registration_lock(database_id, tenant_id.as_u64(), user_id);
    let _guard = reg_lock.lock().await;
    let res = mark_device_invalidated_unlocked(
        state,
        database_id,
        tenant_id,
        user_id,
        device_id,
        expected_token,
        now_ms,
    )
    .await;
    drop(_guard);
    drop(reg_lock);
    state
        .push_providers
        .prune_user_registration_lock(database_id, tenant_id.as_u64(), user_id);
    res
}

/// Mark a device row as invalidated (`invalidated_at_ms = now_ms`) while the
/// caller already holds `user_registration_lock` for `(database_id, tenant_id, user_id)`.
///
/// When `expected_token` is `Some`, skips invalidation and returns `Ok(false)`
/// if the stored `fcm_token` no longer matches (e.g. after a concurrent rotation).
pub async fn mark_device_invalidated_unlocked(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    user_id: &str,
    device_id: &str,
    expected_token: Option<&str>,
    now_ms: u64,
) -> crate::Result<bool> {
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
        return Ok(false);
    };
    if let Value::Object(map) = &mut doc {
        if let Some(expected) = expected_token {
            let matches = matches!(
                map.get("fcm_token"),
                Some(Value::String(current)) if current == expected
            );
            if !matches {
                return Ok(false);
            }
        }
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
    .await?;
    Ok(true)
}
