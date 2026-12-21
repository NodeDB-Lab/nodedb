// SPDX-License-Identifier: BUSL-1.1

//! Full-text serializer for transaction resolve.
//!
//! **Plan-driven.** An `FtsIndexDoc` / `FtsDeleteDoc` buffered inside a
//! transaction carries the complete posting input (collection, surrogate,
//! fields), so it resolves to the exact `FtsIndex` / `FtsDelete` record its
//! autocommit form journals (`wal_dispatch::encode_text_op_record`). A row the
//! same transaction also writes as a document re-derives the same postings at
//! install; an index upsert for one document is idempotent, so the two agree.
//! Searches and analyzer configuration emit nothing.

use nodedb_physical::physical_plan::TextOp;

use super::sink::OpSink;
use crate::control::server::wal_dispatch::encode_text_op_record;
use crate::wal::RedoSubRecord;

/// Append the redo sub-record for a single text plan op to `ops`.
pub(super) fn serialize_text_op(op: &TextOp, ops: &mut dyn OpSink) -> crate::Result<()> {
    if let Some((record_type, payload)) = encode_text_op_record(op)? {
        ops.push(RedoSubRecord {
            record_type: record_type as u32,
            payload,
        });
    }
    Ok(())
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
