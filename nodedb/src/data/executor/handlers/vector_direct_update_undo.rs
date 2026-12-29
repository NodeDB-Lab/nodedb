// SPDX-License-Identifier: BUSL-1.1

//! Undo of a vector direct write that fails after it changed a row.
//!
//! A pre-image is captured before each write: one for each row of an update, one
//! for all rows of a delete. A truncate detaches the whole index instead. When a row fails, the rows written
//! so far are reversed newest first, the failed one included, with the undo a
//! rolled-back transaction uses. It removes the versions and
//! nodes the statement wrote, so no read at any system time finds them.

use nodedb_types::Surrogate;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::partial_refusal::refusal_after_undo;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::vector_write::VectorWriteTarget;
use crate::data::executor::task::ExecutionTask;

use super::super::vector_direct_row::VectorIndexKey;
use super::VectorPlannedRow;

impl CoreLoop {
    /// Rewrite one row of a statement. `undo_log` holds an entry for each row
    /// rewritten before it, and gets this row's entry before the row changes.
    pub(super) fn rewrite_vector_direct_row(
        &mut self,
        index_key: &VectorIndexKey,
        tid: u64,
        collection: &str,
        row: &VectorPlannedRow,
        new_vector: Option<&[f32]>,
        undo_log: &mut Vec<UndoEntry>,
    ) -> Result<(), ErrorCode> {
        if !undo_log.is_empty() {
            crate::fail_point_err!(
                self.fail_scope,
                "vector_direct::update_later_row",
                |detail: String| ErrorCode::Internal { detail }
            );
        }
        let undo = self
            .capture_vector_write_undo(VectorWriteTarget {
                index_key,
                tid,
                collection,
                surrogates: &[row.surrogate],
                ids: &[],
                sidecars: true,
            })
            .map_err(ErrorCode::from)?;
        undo_log.push(undo);
        self.apply_vector_direct_update_row(index_key, tid, collection, row, new_vector)
    }

    /// The one entry that reverses the removal of `surrogates`. Take it before
    /// the first row goes. It also reverses a removal that stopped part way.
    pub(in crate::data::executor::handlers) fn capture_vector_rows_removal(
        &self,
        index_key: &VectorIndexKey,
        tid: u64,
        collection: &str,
        surrogates: &[Surrogate],
    ) -> Result<UndoEntry, ErrorCode> {
        self.capture_vector_write_undo(VectorWriteTarget {
            index_key,
            tid,
            collection,
            surrogates,
            ids: &[],
            sidecars: true,
        })
        .map_err(ErrorCode::from)
    }

    /// Where a test fails the removal of row `at`, after the rows before it
    /// went.
    pub(in crate::data::executor::handlers) fn check_later_removal(
        &self,
        at: usize,
    ) -> Result<(), ErrorCode> {
        if at > 0 {
            crate::fail_point_err!(
                self.fail_scope,
                "vector_direct::remove_later_row",
                |detail: String| ErrorCode::Internal { detail }
            );
        }
        Ok(())
    }

    /// Reverse the writes in `undo_log`, newest first, then answer `error` as
    /// [`refusal_after_undo`] gives it.
    ///
    /// A write that does not reverse leaves the core's state unknown. The
    /// answer is then `RollbackFailed`, which stops the core.
    pub(in crate::data::executor::handlers) fn undo_vector_direct_write(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        undo_log: Vec<UndoEntry>,
        error: ErrorCode,
    ) -> Response {
        let database_id = task.request.database_id.as_u64();
        match self.undo_memory_effects(database_id, tid, undo_log) {
            Ok(()) => self.response_error(task, refusal_after_undo(error)),
            Err(fatal) => self.response_error(task, fatal),
        }
    }
}

#[cfg(all(test, feature = "failpoints"))]
#[path = "vector_direct_update_undo_tests.rs"]
mod tests;
