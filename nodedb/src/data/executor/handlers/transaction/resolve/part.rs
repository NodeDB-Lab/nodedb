// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::ResolveTxnPart`: a session commit reads its resolved redo in
//! parts.
//!
//! Part `0` checks the transaction's guards and resolves it into parts as the
//! serializers produce each record. One part stays in memory. More parts go
//! to the transaction's resolve spill file, one row per part. It then opens
//! the transaction's cursor over the parts and reports the byte length of
//! every part, the sub-record count and the rejected timeseries lines. Every check of the resolve runs there,
//! before the commit proposes any part. A later part reads the cursor.

use nodedb_physical::physical_plan::{
    PhysicalPlan, RejectedLines, ResolvedTxnOpen, ResolvedTxnPart,
};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

use super::cursor::{RESOLVE_FILE, remove_resolve_path};
use super::sink::{FinishedSink, RedoSink, SinkOutput};

/// One `ResolveTxnPart` request.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct PartRequest {
    pub(in crate::data::executor) txn_id: TxnId,
    pub(in crate::data::executor) part: u32,
    pub(in crate::data::executor) max_part_bytes: u64,
}

impl CoreLoop {
    /// Answer one `ResolveTxnPart` request with a [`ResolvedTxnPart`].
    pub(in crate::data::executor) fn execute_resolve_txn_part(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        request: PartRequest,
        plans: &[PhysicalPlan],
    ) -> Response {
        let answer = if request.part == 0 {
            self.open_resolve_cursor(task, tid, request, plans)
        } else {
            self.read_resolve_part(request.txn_id, request.part)
        };
        let encoded = answer.and_then(|part| {
            zerompk::to_msgpack_vec(&part).map_err(|e| {
                ErrorCode::from(crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("resolve part encode: {e}"),
                })
            })
        });
        match encoded {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(code) => self.response_error(task, code),
        }
    }

    /// Check the guards, then resolve the transaction into parts and read
    /// part `0`. A refused guard asks for a retry.
    fn open_resolve_cursor(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        request: PartRequest,
        plans: &[PhysicalPlan],
    ) -> Result<ResolvedTxnPart, ErrorCode> {
        // A repeated part 0 resolves again, so a failed resolve leaves no
        // cursor of an earlier one.
        if let Some(earlier) = self.resolve_cursors.close(request.txn_id) {
            remove_resolve_path(&earlier)?;
        }
        if !self.session_guards_hold(task, tid, plans)? {
            return Err(ErrorCode::OllpRetryRequired);
        }
        self.resolve_into_cursor(task, tid, request, plans)
    }

    /// Part `request.part` of `txn_id`'s open cursor.
    pub(in crate::data::executor) fn read_resolve_part(
        &mut self,
        txn_id: TxnId,
        part: u32,
    ) -> Result<ResolvedTxnPart, ErrorCode> {
        let now = self.hlc.peek();
        self.resolve_cursors
            .read(txn_id, part, now)
            .map(|(bytes, done)| ResolvedTxnPart {
                index: part,
                bytes,
                done,
                opened: None,
            })
            .map_err(ErrorCode::from)
    }

    /// Resolve `plans`, staged under `request.txn_id`, into parts, open the
    /// cursor over them, and read part `0`. Any earlier cursor of the
    /// transaction is closed first.
    ///
    /// A resolve of one part keeps it in memory and creates no file. A
    /// resolve of more parts writes all of them to the transaction's resolve
    /// spill file. The resolve holds one part at a time, and every check runs
    /// before the answer. An error leaves no cursor, and it removes the
    /// spill file when the resolve created one.
    pub(in crate::data::executor) fn resolve_into_cursor(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        request: PartRequest,
        plans: &[PhysicalPlan],
    ) -> Result<ResolvedTxnPart, ErrorCode> {
        let txn_id = request.txn_id;
        if let Some(earlier) = self.resolve_cursors.close(txn_id) {
            remove_resolve_path(&earlier)?;
        }
        let path = txn_spill_dir(&self.data_dir, self.core_id, txn_id).join(RESOLVE_FILE);
        let max_part_bytes = usize::try_from(request.max_part_bytes).unwrap_or(usize::MAX);
        let lease = self.spill_quota.lease(TenantId::new(tid), true);
        let mut sink = RedoSink::spill(&path, max_part_bytes, Some(lease));
        let finished = self
            .resolve_txn_into(task, tid, txn_id, plans, &mut sink)
            .and_then(|()| sink.finish());
        self.finish_resolve_cursor(txn_id, &path, finished)
    }

    /// Finalize a resolve spill sink into an open [`ResolveCursor`] and read part `0`.
    pub(super) fn finish_resolve_cursor(
        &mut self,
        txn_id: TxnId,
        path: &std::path::Path,
        finished: crate::Result<FinishedSink>,
    ) -> Result<ResolvedTxnPart, ErrorCode> {
        let FinishedSink {
            output,
            op_count,
            rejected,
        } = match finished {
            Ok(finished) => finished,
            Err(error) => {
                if remove_resolve_path(path).is_err() {
                    tracing::error!(
                        path = %path.display(),
                        "a failed resolve left its resolve spill file in place"
                    );
                }
                return Err(error.into());
            }
        };
        let (source, len, parts, lease) = match output {
            SinkOutput::Spill {
                source,
                len,
                parts,
                lease,
            } => (source, len, parts, lease),
            #[cfg(test)]
            SinkOutput::Memory(_) => {
                return Err(crate::Error::Internal {
                    detail: format!("{txn_id}: a spill resolve sink finished in memory"),
                }
                .into());
            }
        };
        let now = self.hlc.peek();
        self.resolve_cursors
            .open(txn_id, source, parts, now, lease)?;
        let (bytes, done) = self.resolve_cursors.read(txn_id, 0, now)?;
        Ok(ResolvedTxnPart {
            index: 0,
            bytes,
            done,
            opened: Some(ResolvedTxnOpen {
                len,
                op_count,
                ts_rejected: rejected
                    .into_iter()
                    .map(|(collection, lines)| RejectedLines { collection, lines })
                    .collect(),
            }),
        })
    }
}

#[cfg(test)]
#[path = "part_tests.rs"]
mod tests;
