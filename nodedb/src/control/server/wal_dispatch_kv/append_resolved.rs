// SPDX-License-Identifier: BUSL-1.1

//! WAL append for the mutations of a resolved KV write.

use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalAppender;

use super::append::check_kv_row;
use super::encode::{
    encode_kv_delete, encode_kv_expire, encode_kv_persist, encode_kv_put, encode_kv_reap,
    encode_kv_rewrite,
};

/// Pre-validated and encoded WAL entry for one resolved KV mutation.
pub(super) struct PreparedKvMutation {
    payload: Vec<u8>,
    is_delete: bool,
}

/// Validate and encode one mutation of a resolved KV write without touching
/// the WAL. Uses the absolute expiry already resolved — no clock read here, so
/// redo matches apply.
pub(super) fn prepare_kv_resolved_mutation(
    mutation: &nodedb_physical::physical_plan::KvResolvedMutation,
) -> crate::Result<PreparedKvMutation> {
    use nodedb_physical::physical_plan::KvResolvedMutation as M;
    match mutation {
        M::Put {
            collection,
            key,
            value,
            ttl_ms,
            expire_at_ms,
            surrogate,
            precondition: _,
            expected_expire_at_ms: _,
        } => {
            check_kv_row(collection.as_str(), key, value)?;
            let payload = encode_kv_put(
                collection.as_str(),
                key,
                value,
                *ttl_ms,
                // Always explicit, `0` included: `0` is this write's decided
                // "no expiry", not an absent field to re-derive `ttl_ms` from.
                Some(*expire_at_ms),
                surrogate.as_u32(),
                // The resolve already fitted the image, so replay re-types
                // nothing.
                &[],
            )?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: false,
            })
        }
        M::Rewrite {
            collection,
            key,
            value,
            ttl_ms,
            expire_at_ms,
            precondition: _,
            expected_expire_at_ms: _,
        } => {
            check_kv_row(collection.as_str(), key, value)?;
            let payload =
                encode_kv_rewrite(collection.as_str(), key, value, *ttl_ms, *expire_at_ms)?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: false,
            })
        }
        M::Delete {
            collection,
            key,
            precondition: _,
            expected_expire_at_ms: _,
        } => {
            let payload = encode_kv_delete(collection.as_str(), std::slice::from_ref(key))?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: true,
            })
        }
        M::Expire {
            collection,
            key,
            ttl_ms,
            resolved_now_ms,
            precondition: _,
        } => {
            let payload = encode_kv_expire(
                collection.as_str(),
                key,
                *ttl_ms,
                resolved_now_ms.saturating_add(*ttl_ms),
            )?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: false,
            })
        }
        M::Persist {
            collection,
            key,
            precondition: _,
        } => {
            let payload = encode_kv_persist(collection.as_str(), key)?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: false,
            })
        }
        M::Reap {
            collection,
            key,
            expire_at_ms,
        } => {
            let payload = encode_kv_reap(collection.as_str(), key, *expire_at_ms)?;
            Ok(PreparedKvMutation {
                payload,
                is_delete: false,
            })
        }
    }
}

/// Append one pre-validated, pre-encoded KV mutation and return its LSN.
pub(super) fn append_prepared_kv_mutation(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    prepared: &PreparedKvMutation,
) -> crate::Result<crate::types::Lsn> {
    if prepared.is_delete {
        wal.append_delete(tenant_id, vshard_id, database_id, &prepared.payload)
    } else {
        wal.append_put(tenant_id, vshard_id, database_id, &prepared.payload)
    }
}
