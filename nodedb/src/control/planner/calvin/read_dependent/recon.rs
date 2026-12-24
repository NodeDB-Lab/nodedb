// SPDX-License-Identifier: BUSL-1.1

//! The coordinator's read of a row a read-dependent transaction depends on.
//!
//! The read reaches the row's vShard owner through the gateway as one atomic
//! `MaterializeScan` (`only_key: Some(key)`) so value bytes and absolute
//! `expire_at_ms` come from a single engine probe under one clock instant —
//! matching the passive read the source vShard takes under Calvin's locks.

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use crate::control::maintenance::clone_materializer::parse_materialize_scan_payload;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

/// Atomic snapshot of one KV row read during cross-shard `TRANSFER_ITEM`
/// reconnaissance: stored value bytes plus absolute expiry (`0` = persistent).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct KvMovedItem {
    pub value: Vec<u8>,
    pub expire_at_ms: u64,
}

/// Read stored value bytes AND absolute `expire_at_ms` of key-value row `key`
/// of `collection` in a single atomic round-trip on the collection's vShard
/// owner. Returns `Ok(None)` when absent or expired, and propagates any
/// payload decode error instead of silently stripping TTL.
pub(super) async fn read_kv_row_with_expiry(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &QualifiedCollection,
    key: &[u8],
) -> crate::Result<Option<KvMovedItem>> {
    let plan = PhysicalPlan::Kv(KvOp::MaterializeScan {
        collection: collection.clone(),
        cursor: Vec::new(),
        count: 1,
        system_time: nodedb_types::SystemTimeScope::Current,
        only_key: Some(key.to_vec()),
    });
    let gateway = state.installed_gateway()?;
    let ctx = crate::control::gateway::core::QueryContext {
        tenant_id,
        trace_id: TraceId::ZERO,
        database_id,
        txn_id: None,
        linearizable: true,
    };
    let payloads = gateway.execute_internal(&ctx, plan).await?;
    let Some(payload) = payloads.into_iter().next().filter(|b| !b.is_empty()) else {
        return Ok(None);
    };
    decode_moved_item_payload(&payload, key)
}

/// Decode a `MaterializeScan` response payload into [`KvMovedItem`] for `key`.
/// Malformed payloads return `Err(Error::Serialization)` rather than falling
/// back to a zero TTL.
pub(super) fn decode_moved_item_payload(
    payload: &[u8],
    key: &[u8],
) -> crate::Result<Option<KvMovedItem>> {
    let (entries, _) = parse_materialize_scan_payload(payload)?;
    Ok(entries
        .into_iter()
        .find(|entry| entry.key == key)
        .map(|entry| KvMovedItem {
            value: entry.value,
            expire_at_ms: entry.stamp.expire_at_ms,
        }))
}
