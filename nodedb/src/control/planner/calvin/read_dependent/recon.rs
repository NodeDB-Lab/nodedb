// SPDX-License-Identifier: BUSL-1.1

//! The coordinator's read of a row a read-dependent transaction depends on.
//!
//! The read reaches the row's vShard owner through the gateway, as a
//! `SELECT` does, and returns the stored bytes a passive read of the same
//! row returns under the transaction's locks. The active participants
//! compare the two, so the read carries no row filter: both sides see the
//! row as stored.

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, TraceId};

/// The stored bytes of key-value row `key` of `collection`, read on the
/// collection's vShard owner. `None` when the row is absent.
pub(super) async fn read_kv_row(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &QualifiedCollection,
    key: &[u8],
) -> crate::Result<Option<Vec<u8>>> {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: collection.clone(),
        key: key.to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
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
    // A KV get routes to the collection's one vShard. An absent row answers
    // with an empty payload: a stored row is a msgpack image, never empty.
    Ok(payloads
        .into_iter()
        .next()
        .filter(|bytes| !bytes.is_empty()))
}

/// Remaining TTL in milliseconds of key-value row `key` of `collection` on its
/// vShard owner, or `0` when the row is absent or persistent.
pub(super) async fn read_kv_ttl_ms(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &QualifiedCollection,
    key: &[u8],
) -> crate::Result<u64> {
    let plan = PhysicalPlan::Kv(KvOp::GetTtl {
        collection: collection.clone(),
        key: key.to_vec(),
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
    let Some(bytes) = payloads.into_iter().next().filter(|b| !b.is_empty()) else {
        return Ok(0);
    };
    let ttl_ms = nodedb_types::json_from_msgpack(&bytes)
        .ok()
        .and_then(|v| v.get("ttl_ms").and_then(|n| n.as_i64()))
        .unwrap_or(-1);
    Ok(u64::try_from(ttl_ms).unwrap_or(0))
}
