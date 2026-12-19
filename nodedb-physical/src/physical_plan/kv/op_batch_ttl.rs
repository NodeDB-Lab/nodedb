// SPDX-License-Identifier: Apache-2.0

//! Per-entry TTL helpers of a `KvOp::BatchPut`.

use super::op::KvOp;

impl KvOp {
    /// Return the TTL (in milliseconds) for `entry_index` of a `BatchPut`,
    /// defaulting to `0` when `entry_ttls_ms` is empty or shorter than `entries`.
    pub fn batch_entry_ttl_ms(entry_ttls_ms: &[u64], entry_index: usize) -> u64 {
        entry_ttls_ms.get(entry_index).copied().unwrap_or(0)
    }

    /// Return a `count`-length slice of per-entry TTLs, padding with `0` when
    /// `entry_ttls_ms` is empty or shorter than `count`.
    pub fn normalize_batch_ttls(
        entry_ttls_ms: &[u64],
        count: usize,
    ) -> std::borrow::Cow<'_, [u64]> {
        if entry_ttls_ms.len() == count {
            std::borrow::Cow::Borrowed(entry_ttls_ms)
        } else {
            let mut out = Vec::with_capacity(count);
            for i in 0..count {
                out.push(Self::batch_entry_ttl_ms(entry_ttls_ms, i));
            }
            std::borrow::Cow::Owned(out)
        }
    }
}
