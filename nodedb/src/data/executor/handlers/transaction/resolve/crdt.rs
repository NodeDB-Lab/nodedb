// SPDX-License-Identifier: BUSL-1.1

//! CRDT serializer for transaction resolve.
//!
//! **Plan-driven.** A CRDT write buffered inside a transaction is an intent —
//! a document-row upsert or delete, a block-list mutation, a snapshot import —
//! that the live handler re-executes against the collection's Loro state. The
//! sub-record is the exact record the autocommit path journals for the same op
//! (`wal_dispatch::encode_crdt_op_record`), so the CRDT replay arm re-executes
//! it on restart and on every replica applying the committed record.
//!
//! A raw `Apply` / `ApplyAuthenticated` delta is refused inside a transaction
//! before it is buffered; reaching resolve is a typed error, never a silent
//! drop. Reads, constraint installs, policy changes and history compaction
//! emit nothing.

use nodedb_physical::physical_plan::CrdtOp;

use super::sink::OpSink;
use crate::control::server::wal_dispatch::encode_crdt_op_record;
use crate::wal::RedoSubRecord;

/// Refuse a CRDT op that no transaction resolves: a raw `Apply` /
/// `ApplyAuthenticated` delta. It applies through its own admission, outside
/// any transaction. Every other op passes.
pub(super) fn refuse_crdt_op(op: &CrdtOp) -> crate::Result<()> {
    if matches!(op, CrdtOp::Apply { .. } | CrdtOp::ApplyAuthenticated { .. }) {
        return Err(crate::Error::PlanError {
            detail: "CRDT Apply is not supported inside a transaction".to_string(),
        });
    }
    Ok(())
}

/// Append the redo sub-record for a single CRDT plan op to `ops`.
pub(super) fn serialize_crdt_op(op: &CrdtOp, ops: &mut dyn OpSink) -> crate::Result<()> {
    refuse_crdt_op(op)?;
    if let Some((kind, payload)) = encode_crdt_op_record(op)? {
        ops.push(RedoSubRecord {
            record_type: kind.record_type() as u32,
            payload,
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "crdt_tests.rs"]
mod tests;
