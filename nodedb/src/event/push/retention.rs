// SPDX-License-Identifier: BUSL-1.1

//! Periodic retention garbage collection for `_push_outbox` (7 days) and
//! `_push_deliveries` (14 days).

use std::time::Duration;

use nodedb_types::Value;

use super::store_ops::{
    PUSH_DELIVERIES_COLLECTION, PUSH_OUTBOX_COLLECTION, internal_point_delete,
    scan_push_collection_page,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// Retain `_push_outbox` documents for 7 days.
pub const OUTBOX_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
/// Retain `_push_deliveries` documents for 14 days.
pub const DELIVERIES_RETENTION_MS: u64 = 14 * 24 * 60 * 60 * 1_000;
/// Interval between retention GC passes.
pub const RETENTION_GC_INTERVAL: Duration = Duration::from_secs(3_600);

const GC_SCAN_PAGE_SIZE: usize = 500;

/// Compute the inclusive expiration cutoff timestamp in Unix epoch ms.
pub fn retention_cutoff_ms(now_ms: u64, retention_ms: u64) -> u64 {
    now_ms.saturating_sub(retention_ms)
}

fn row_id(val: &Value) -> Option<String> {
    let Value::Object(map) = val else {
        return None;
    };
    match map.get("id").or_else(|| map.get("outbox_id")) {
        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

fn row_timestamp_ms(val: &Value, field: &str) -> Option<u64> {
    let Value::Object(map) = val else {
        return None;
    };
    match map.get(field) {
        Some(Value::Integer(ts)) if *ts >= 0 => Some(*ts as u64),
        _ => None,
    }
}

async fn prune_collection(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    ts_field: &str,
    cutoff_ms: u64,
    op_name: &str,
) -> crate::Result<usize> {
    let mut deleted = 0usize;
    let mut offset = 0usize;
    loop {
        let Some(rows) = scan_push_collection_page(
            state,
            database_id,
            tenant_id,
            collection,
            &[],
            offset,
            GC_SCAN_PAGE_SIZE,
        )
        .await?
        else {
            break;
        };
        if rows.is_empty() {
            break;
        }
        let fetched = rows.len();
        let mut page_deleted = 0usize;
        for row in rows {
            let Some(ts) = row_timestamp_ms(&row, ts_field) else {
                continue;
            };
            if ts >= cutoff_ms {
                continue;
            }
            let Some(id) = row_id(&row) else {
                continue;
            };
            if internal_point_delete(state, database_id, tenant_id, collection, &id, op_name)
                .await?
            {
                deleted = deleted.saturating_add(1);
                page_deleted = page_deleted.saturating_add(1);
            }
        }
        if fetched < GC_SCAN_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(fetched.saturating_sub(page_deleted));
    }
    Ok(deleted)
}

/// Delete expired rows from `_push_outbox` (> 7d) and `_push_deliveries` (> 14d)
/// using `EventSource::InternalSink`. Returns the total number of deleted rows.
pub async fn prune_expired_push_rows(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    now_ms: u64,
) -> crate::Result<usize> {
    let tid = TenantId::new(tenant_id);
    let outbox_deleted = prune_collection(
        state,
        database_id,
        tid,
        PUSH_OUTBOX_COLLECTION,
        "created_at_ms",
        retention_cutoff_ms(now_ms, OUTBOX_RETENTION_MS),
        "push_outbox_gc",
    )
    .await?;
    let deliveries_deleted = prune_collection(
        state,
        database_id,
        tid,
        PUSH_DELIVERIES_COLLECTION,
        "updated_at_ms",
        retention_cutoff_ms(now_ms, DELIVERIES_RETENTION_MS),
        "push_deliveries_gc",
    )
    .await?;
    Ok(outbox_deleted.saturating_add(deliveries_deleted))
}
