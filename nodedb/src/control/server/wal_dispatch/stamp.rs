// SPDX-License-Identifier: BUSL-1.1

//! Write the funnel's minted LSN back into the plan it is about to enqueue.

#![deny(clippy::wildcard_enum_match_arm)]

use crate::bridge::envelope::PhysicalPlan;
use crate::types::Lsn;
use nodedb_physical::physical_plan::ArrayOp;

/// Overwrite the LSN carried *inside* `plan` with `lsn` — the LSN of the
/// durable record the funnel minted for this write.
///
/// Almost every engine takes its committed version from `Request.wal_lsn`,
/// which the funnel stamps on the envelope; for those plans this is a no-op.
/// The array engine is the exception: `handle_array_put` / `handle_array_delete`
/// stamp each tile version from the LSN carried in the plan, while WAL replay
/// stamps the same tile version from the record header
/// (`data/executor/wal_replay/array.rs`). Both must be the SAME number, or a
/// replayed cell carries a different version than the live cell it is meant to
/// reproduce. Rewriting the plan here — once, next to the mint — is what makes
/// the two agree by construction; no caller can allocate an LSN of its own and
/// hope it matches.
///
/// The match over [`PhysicalPlan`] and [`ArrayOp`] is exhaustive
/// (`wildcard_enum_match_arm` is denied), so a future plan variant that carries
/// its own LSN must decide by name whether the funnel's LSN belongs in it.
pub fn stamp_minted_lsn(plan: &mut PhysicalPlan, lsn: Lsn) {
    match plan {
        PhysicalPlan::Array(op) => stamp_array_op(op, lsn),
        // Every other engine reads its committed version off the request
        // envelope; nothing inside these plans names a WAL record.
        PhysicalPlan::Document(_)
        | PhysicalPlan::Vector(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Columnar(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Kv(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => {}
    }
}

fn stamp_array_op(op: &mut ArrayOp, lsn: Lsn) {
    match op {
        ArrayOp::Put { wal_lsn, .. } | ArrayOp::Delete { wal_lsn, .. } => *wal_lsn = lsn.as_u64(),
        // `Flush`'s `wal_lsn` is the segment's flush watermark — the WAL
        // frontier the flushed tiles are complete up to — not the LSN of a
        // record. It appends nothing, so the funnel mints no LSN for it and
        // this arm is never reached with one. Every remaining variant is a
        // read / DDL that carries no LSN at all.
        ArrayOp::Flush { .. }
        | ArrayOp::OpenArray { .. }
        | ArrayOp::Slice { .. }
        | ArrayOp::SurrogateBitmapScan { .. }
        | ArrayOp::Aggregate { .. }
        | ArrayOp::Elementwise { .. }
        | ArrayOp::DropArray { .. }
        | ArrayOp::RekeyArray { .. }
        | ArrayOp::PurgeArrayDrop { .. }
        | ArrayOp::Compact { .. } => {}
    }
}

#[cfg(test)]
#[path = "stamp_tests.rs"]
mod tests;
