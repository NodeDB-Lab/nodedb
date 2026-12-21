// SPDX-License-Identifier: BUSL-1.1

//! WAL append dispatch for `PhysicalPlan::Array(ArrayOp)`.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_physical::physical_plan::ArrayOp;

use crate::engine::array::wal::{encode_delete_spliced, encode_put_spliced};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalAppender;

/// Append the WAL record for a single `ArrayOp`, returning the allocated LSN
/// for the cell write variants (`Some`) or `None` for every read / slice /
/// maintenance variant that carries no durable per-write effect on THIS path.
///
/// The match over [`ArrayOp`] is **exhaustive** (`wildcard_enum_match_arm` is
/// denied), so a future write variant cannot silently become non-durable.
pub(super) fn wal_append_array_op(
    wal: WalAppender<'_>,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    op: &ArrayOp,
) -> crate::Result<Option<Lsn>> {
    let appended = match op {
        ArrayOp::Put {
            array_id,
            cells_msgpack,
            provenance,
            vshard_id: placement,
            ..
        } => {
            // The plan's cell bytes go into the record as they are: the
            // record is byte-identical to one encoded from the decoded cells.
            let bytes = encode_put_spliced(array_id, *placement, cells_msgpack, provenance)
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("wal array put encode: {e}"),
                })?;
            Some(wal.append_array_put(tenant_id, vshard_id, database_id, &bytes)?)
        }
        ArrayOp::Delete {
            array_id,
            coords_msgpack,
            provenance,
            vshard_id: placement,
            ..
        } => {
            let bytes = encode_delete_spliced(array_id, *placement, coords_msgpack, provenance)
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("wal array delete encode: {e}"),
                })?;
            Some(wal.append_array_delete(tenant_id, vshard_id, database_id, &bytes)?)
        }
        // NotAWrite — reads / query ops / DDL that produces no engine mutation here.
        // `OpenArray` attaches a schema (catalog-durable); `DropArray` is a
        // per-core store-cache release broadcast after the durable catalog drop
        // (idempotent, no logical cell mutation); the rest are pure reads.
        ArrayOp::OpenArray { .. }
        | ArrayOp::Slice { .. }
        | ArrayOp::SurrogateBitmapScan { .. }
        | ArrayOp::Aggregate { .. }
        | ArrayOp::Elementwise { .. }
        | ArrayOp::DropArray { .. }
        | ArrayOp::RekeyArray { .. }
        | ArrayOp::PurgeArrayDrop { .. } => None,
        // DurableElsewhere — the flushed / compacted segment is rebuilt on replay
        // from the already-durable Put/Delete WAL records; Flush and Compact only
        // reorganize on-disk tile layout, creating no new logical cell.
        ArrayOp::Flush { .. } | ArrayOp::Compact { .. } => None,
    };
    Ok(appended)
}

#[cfg(test)]
#[path = "array_tests.rs"]
mod tests;
