// SPDX-License-Identifier: BUSL-1.1

//! Spatial serializer for transaction resolve.
//!
//! **Plan-driven, not overlay-driven.** `SpatialOp::Insert` / `SpatialOp::Delete`
//! plan nodes already carry the complete absolute post-image (collection,
//! field, surrogate, geometry, provenance) needed to reconstruct the
//! engine-native `SpatialPut` / `SpatialDelete` WAL sub-record. Unlike KV
//! `Incr` or a document field merge, there is no accumulation across the plan
//! set to resolve — each op is already the final value — so no overlay walk
//! is needed; this mirrors the vector serializer's plan-driven shape, not the
//! KV / document / graph overlay-driven family.
//!
//! `stage_spatial_insert` / `stage_spatial_delete` (`stage_write/stage_spatial.rs`)
//! DO write into the shared per-transaction overlay, but only so a later
//! same-transaction spatial `SELECT` observes the write before COMMIT
//! (`overlay::spatial_merge`); that overlay entry is a read-your-own-writes
//! aid and is never consulted here.
//!
//! Reuses [`encode_spatial_put_payload`] / [`encode_spatial_delete_payload`]
//! (`control::server::wal_dispatch_fts_spatial`), the SAME builders the sync
//! ingest autocommit path (`control::server::sync::spatial_handler`) uses to
//! append its `SpatialPut` / `SpatialDelete` WAL records, so producer and
//! `replay_spatial_wal` never drift.
//!
//! ## Provenance
//!
//! A spatial write from the Lite sync path carries its producer provenance. A
//! write from SQL carries none, and resolve writes the empty provenance
//! (`producer_id` 0) in its place, as the autocommit spatial WAL path does.
//! Replay and the sync gate treat producer 0 as "no producer": no
//! high-water mark moves and no undo is captured for one.
//!
//! ## Reads
//!
//! `SpatialOp::Scan` is read-only and emits no redo sub-record.

use nodedb_physical::physical_plan::SpatialOp;
use nodedb_wal::record::RecordType;

use super::sink::OpSink;
use crate::control::server::wal_dispatch::{
    encode_spatial_delete_payload, encode_spatial_put_payload,
};
use crate::wal::RedoSubRecord;

/// Append the redo sub-record for a single spatial plan op to `ops`.
///
/// `Insert` / `Delete` serialize to their engine-native `SpatialPut` /
/// `SpatialDelete` shape. `Scan` emits nothing.
pub(super) fn serialize_spatial_op(op: &SpatialOp, ops: &mut dyn OpSink) -> crate::Result<()> {
    match op {
        SpatialOp::Insert {
            collection,
            field,
            surrogate,
            geometry,
            provenance,
        } => {
            let prov = provenance.clone().unwrap_or_default();
            let payload = encode_spatial_put_payload(
                collection.as_str(),
                field,
                *surrogate,
                geometry,
                &prov,
            )?;
            let bytes = payload.to_bytes().map_err(crate::Error::Wal)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::SpatialPut as u32,
                payload: bytes,
            });
            Ok(())
        }
        SpatialOp::Delete {
            collection,
            field,
            surrogate,
            provenance,
        } => {
            let prov = provenance.clone().unwrap_or_default();
            let payload =
                encode_spatial_delete_payload(collection.as_str(), field, *surrogate, &prov);
            let bytes = payload.to_bytes().map_err(crate::Error::Wal)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::SpatialDelete as u32,
                payload: bytes,
            });
            Ok(())
        }

        // Read-only: no persisted post-image.
        SpatialOp::Scan { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "spatial_tests.rs"]
mod tests;
