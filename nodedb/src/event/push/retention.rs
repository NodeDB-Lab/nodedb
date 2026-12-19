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
pub(super) const MAX_GC_BATCH: usize = 2_048;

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

/// Parse a minimal RFC3339/ISO-8601 UTC timestamp (`YYYY-MM-DDTHH:MM:SS[.fff]Z`)
/// into Unix epoch milliseconds without extra dependencies.
fn parse_rfc3339_ms(s: &str) -> Option<u64> {
    let b = s.trim().as_bytes();
    if b.len() < 20 || (b[10] != b'T' && b[10] != b't' && b[10] != b' ') {
        return None;
    }
    let parse_u64 = |range: std::ops::Range<usize>| -> Option<u64> {
        std::str::from_utf8(b.get(range)?).ok()?.parse().ok()
    };
    let year = parse_u64(0..4)?;
    let month = parse_u64(5..7)?;
    let day = parse_u64(8..10)?;
    let hour = parse_u64(11..13)?;
    let minute = parse_u64(14..16)?;
    let second = parse_u64(17..19)?;
    if b.get(4) != Some(&b'-')
        || b.get(7) != Some(&b'-')
        || b.get(13) != Some(&b':')
        || b.get(16) != Some(&b':')
        || !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour > 23
        || minute > 59
        || second > 60
        || year < 1970
    {
        return None;
    }
    // Convert civil date to days since 1970-01-01 (Howard Hinnant's algorithm).
    let y = if month <= 2 { year - 1 } else { year } as i64;
    let m = month as i64;
    let d = day as i64;
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    if days < 0 {
        return None;
    }
    let secs = (days as u64)
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    let mut ms = secs.checked_mul(1_000)?;
    let mut idx = 19;
    if b.get(idx) == Some(&b'.') {
        idx += 1;
        let start = idx;
        while idx < b.len() && b[idx].is_ascii_digit() {
            idx += 1;
        }
        let frac = std::str::from_utf8(&b[start..idx]).ok()?;
        let mut frac_ms = 0u64;
        for (i, ch) in frac.bytes().take(3).enumerate() {
            frac_ms += ((ch - b'0') as u64) * 10u64.pow(2 - i as u32);
        }
        ms = ms.checked_add(frac_ms)?;
    }
    if !matches!(b.get(idx), Some(b'Z' | b'z')) {
        return None;
    }
    Some(ms)
}

fn row_timestamp_ms(val: &Value, int_field: &str, str_field: &str) -> Option<u64> {
    let Value::Object(map) = val else {
        return None;
    };
    if let Some(Value::Integer(ts)) = map.get(int_field)
        && *ts >= 0
    {
        return Some(*ts as u64);
    }
    if let Some(Value::String(s)) = map.get(str_field) {
        return parse_rfc3339_ms(s);
    }
    None
}

struct PruneTarget<'a> {
    collection: &'a str,
    int_ts_field: &'a str,
    str_ts_field: &'a str,
    cutoff_ms: u64,
    op_name: &'a str,
}

async fn prune_collection(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    target: &PruneTarget<'_>,
) -> crate::Result<usize> {
    let mut to_delete = Vec::new();
    let mut offset = 0usize;
    loop {
        if to_delete.len() >= MAX_GC_BATCH {
            break;
        }
        let Some(rows) = scan_push_collection_page(
            state,
            database_id,
            tenant_id,
            target.collection,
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
        for row in rows {
            let Some(ts) = row_timestamp_ms(&row, target.int_ts_field, target.str_ts_field) else {
                continue;
            };
            if ts >= target.cutoff_ms {
                continue;
            }
            if let Some(id) = row_id(&row) {
                to_delete.push(id);
                if to_delete.len() >= MAX_GC_BATCH {
                    break;
                }
            }
        }
        if fetched < GC_SCAN_PAGE_SIZE {
            break;
        }
        offset = offset.saturating_add(fetched);
    }
    let mut deleted = 0usize;
    for id in to_delete {
        if internal_point_delete(
            state,
            database_id,
            tenant_id,
            target.collection,
            &id,
            target.op_name,
        )
        .await?
        {
            deleted = deleted.saturating_add(1);
        }
    }
    Ok(deleted)
}

/// Outcome of a single retention GC pass for one `(database_id, tenant_id)` scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionResult {
    pub deleted: usize,
    pub hit_cap: bool,
}

/// Delete expired rows from `_push_outbox` (> 7d, only when `allow_outbox_gc` is true)
/// and `_push_deliveries` (> 14d) using `EventSource::InternalSink`.
pub async fn prune_expired_push_rows(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    now_ms: u64,
    allow_outbox_gc: bool,
) -> crate::Result<RetentionResult> {
    let tid = TenantId::new(tenant_id);
    let outbox_deleted = if allow_outbox_gc {
        let target = PruneTarget {
            collection: PUSH_OUTBOX_COLLECTION,
            int_ts_field: "created_at_ms",
            str_ts_field: "created_at",
            cutoff_ms: retention_cutoff_ms(now_ms, OUTBOX_RETENTION_MS),
            op_name: "push_outbox_gc",
        };
        prune_collection(state, database_id, tid, &target).await?
    } else {
        0
    };
    let deliveries_target = PruneTarget {
        collection: PUSH_DELIVERIES_COLLECTION,
        int_ts_field: "updated_at_ms",
        str_ts_field: "updated_at",
        cutoff_ms: retention_cutoff_ms(now_ms, DELIVERIES_RETENTION_MS),
        op_name: "push_deliveries_gc",
    };
    let deliveries_deleted = prune_collection(state, database_id, tid, &deliveries_target).await?;
    Ok(RetentionResult {
        deleted: outbox_deleted.saturating_add(deliveries_deleted),
        hit_cap: outbox_deleted >= MAX_GC_BATCH || deliveries_deleted >= MAX_GC_BATCH,
    })
}
