// SPDX-License-Identifier: BUSL-1.1

//! Expiry resolution helpers for KV WAL record encoding.

use nodedb_physical::physical_plan::KvOp;

pub(super) fn checked_expire_at(now_ms: u64, ttl_ms: u64) -> crate::Result<u64> {
    now_ms
        .checked_add(ttl_ms)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!(
                "kv expiry overflow: now_ms={now_ms} + ttl_ms={ttl_ms} exceeds u64::MAX"
            ),
        })
}

/// Resolve `now_ms` and the absolute expiry for a TTL-bearing write, once.
/// Both `None` when `ttl_ms == 0`. `now_override` supplies the instant when
/// decided elsewhere — see [`super::append::wal_append_kv_op`].
pub(super) fn resolve_expiry(
    ttl_ms: u64,
    now_override: Option<u64>,
) -> crate::Result<(Option<u64>, Option<u64>)> {
    if ttl_ms == 0 {
        Ok((None, None))
    } else {
        let now_ms = now_override.unwrap_or_else(crate::engine::kv::current_ms);
        let expire_at_ms = checked_expire_at(now_ms, ttl_ms)?;
        Ok((Some(now_ms), Some(expire_at_ms)))
    }
}

/// Resolve `now_ms` and per-entry absolute expiries for a `BatchPut` write,
/// once. `now_ms` is `None` (and all expiries `None`) when every entry has
/// `ttl_ms == 0`. Whenever any entry has `ttl_ms > 0`, resolves `now_ms` once
/// and computes `Some(now_ms + ttl_ms)` for each positive-TTL entry (`None` for
/// `0` = persistent).
pub(super) fn resolve_batch_expiry(
    entry_ttls_ms: &[u64],
    entries_len: usize,
    now_override: Option<u64>,
) -> crate::Result<(Option<u64>, Vec<Option<u64>>)> {
    let any_ttl = entry_ttls_ms.iter().take(entries_len).any(|&t| t > 0);
    if !any_ttl {
        return Ok((None, vec![None; entries_len]));
    }
    let now_ms = now_override.unwrap_or_else(crate::engine::kv::current_ms);
    let mut expiries = Vec::with_capacity(entries_len);
    for idx in 0..entries_len {
        let ttl_ms = KvOp::batch_entry_ttl_ms(entry_ttls_ms, idx);
        if ttl_ms == 0 {
            expiries.push(None);
        } else {
            expiries.push(Some(checked_expire_at(now_ms, ttl_ms)?));
        }
    }
    Ok((Some(now_ms), expiries))
}
