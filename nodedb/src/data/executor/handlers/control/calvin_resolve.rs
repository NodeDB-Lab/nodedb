// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::CalvinResolve` handler: resolve a staged Calvin transaction's
//! write plans into the parts of one replayable redo, WITHOUT mutating base.
//!
//! Resolves through `CoreLoop::resolve_into_cursor`, as the session resolve
//! of `MetaOp::ResolveTxnPart` does, but sources its plans and tenant scope
//! from Calvin's own staging state instead of a session transaction's: the
//! plans buffered in `commit_pending` under `(epoch, position, vshard)` (by
//! [`CoreLoop::execute_calvin_execute_static`]) and the per-core
//! `txn_overlays` / `graph_txn_overlays` entries staged under the
//! corresponding synthetic `TxnId` (by
//! [`CoreLoop::stage_calvin_overlay`][super::calvin_overlay_stage]). The
//! slice's parts go into the synthetic transaction's resolve spill file,
//! which the staged state's teardown removes with its spill directory.
//!
//! The answer is a [`CalvinResolvedPart`]: one part, and on part `0` the
//! reply the staged plans decided, as a
//! [`nodedb_physical::physical_plan::CalvinReplySpec`].

use nodedb_physical::physical_plan::{CalvinReplySpec, CalvinResolvedPart};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::commit_pending::StagedPlans;
use crate::data::executor::handlers::transaction::resolve::PartRequest;
use crate::data::executor::task::ExecutionTask;

use super::calvin_txn_id::calvin_synthetic_txn_id;

/// One `CalvinResolve` request.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct CalvinPartRequest {
    pub(in crate::data::executor) epoch: u64,
    pub(in crate::data::executor) position: u32,
    pub(in crate::data::executor) part: u32,
    pub(in crate::data::executor) max_part_bytes: u64,
}

impl CoreLoop {
    /// Answer one `CalvinResolve` request with a [`CalvinResolvedPart`].
    ///
    /// Part `0` resolves the Calvin transaction staged under
    /// `(epoch, position)` on this vshard into its resolve spill file,
    /// without touching any base engine, and answers the first part with the
    /// staged reply. A later part reads the slice's cursor.
    ///
    /// Errors (rather than silently dropping data or producing an empty
    /// record) when no `commit_pending` entry exists for
    /// `(epoch, position, vshard)` — the transaction was never staged (or was
    /// already installed/dropped), and there is nothing to resolve.
    ///
    /// `DocumentOp::BulkUpdate` / `BulkDelete` plans are staged into the
    /// overlay by `stage_calvin_overlay` (via the predicted-surrogate-set
    /// primitives in `calvin_overlay_stage_bulk`) the same as any other
    /// write, so no separate completeness check is needed here — a plan
    /// missing its required `ollp_predicted_surrogates` already failed loudly
    /// at staging time, before it could ever reach `commit_pending`.
    pub(in crate::data::executor) fn execute_calvin_resolve(
        &mut self,
        task: &ExecutionTask,
        request: CalvinPartRequest,
    ) -> Response {
        let answer = self.calvin_resolve_part(task, request).and_then(|part| {
            zerompk::to_msgpack_vec(&part).map_err(|error| ErrorCode::Internal {
                detail: format!(
                    "calvin resolve: encode part {} of epoch={} position={}: {error}",
                    request.part, request.epoch, request.position
                ),
            })
        });
        match answer {
            Ok(bytes) => self.response_with_payload(task, bytes),
            Err(code) => self.response_error(task, code),
        }
    }

    fn calvin_resolve_part(
        &mut self,
        task: &ExecutionTask,
        request: CalvinPartRequest,
    ) -> Result<CalvinResolvedPart, ErrorCode> {
        let CalvinPartRequest {
            epoch,
            position,
            part,
            max_part_bytes,
        } = request;
        let vshard_id = task.request.vshard_id.as_u32();
        let synthetic_txn_id = calvin_synthetic_txn_id(epoch, position, vshard_id)?;
        if part > 0 {
            return Ok(CalvinResolvedPart {
                part: self.read_resolve_part(synthetic_txn_id, part)?,
                reply: None,
            });
        }

        // Clone the staged plans, the deterministic epoch anchor, and the
        // staged reply out of `commit_pending` so the `&mut self` resolve
        // call does not overlap the immutable borrow of the pending buffer.
        let Some(pending) = self
            .calvin
            .commit_pending
            .get(&(epoch, position, vshard_id))
        else {
            return Err(ErrorCode::Internal {
                detail: format!(
                    "calvin resolve: no staged commit for epoch={epoch} position={position} \
                     vshard={vshard_id} (must be staged via CalvinExecuteStatic before \
                     CalvinResolve)"
                ),
            });
        };
        let (tid, plans, epoch_system_ms, reply) = (
            pending.tenant_id.as_u64(),
            pending.plans.clone(),
            pending.epoch_system_ms,
            CalvinReplySpec::from(&pending.reply),
        );

        // Restore the epoch's deterministic time anchor around resolve. The
        // graph and document versions take the transaction's ordinal. Every
        // participant derives it from the same epoch instant and position, so
        // a cross-shard edge's two homes write one version key, and every
        // replica stamps the transaction's documents alike. The redo record
        // carries the stamps, so every install writes the same version key.
        // The local clock folds the ordinal in, so a later local write stamps
        // above it. Every attempt of the slice resolves the same parts.
        let txn_ordinal = nodedb_types::calvin_txn_ordinal(epoch_system_ms, position);
        self.hlc.update_from_remote(txn_ordinal);
        let prev_epoch_ms = self.epoch_system_ms;
        self.epoch_system_ms = Some(epoch_system_ms);
        self.apply_scope.calvin_txn_ordinal = Some(txn_ordinal);
        let resolved = match &plans {
            StagedPlans::Inline(plans) => self.resolve_into_cursor(
                task,
                tid,
                PartRequest {
                    txn_id: synthetic_txn_id,
                    part: 0,
                    max_part_bytes,
                },
                plans,
            ),
            StagedPlans::Spilled { path } => self.resolve_spilled_into_cursor(
                task,
                tid,
                PartRequest {
                    txn_id: synthetic_txn_id,
                    part: 0,
                    max_part_bytes,
                },
                path,
            ),
        };
        self.apply_scope.calvin_txn_ordinal = None;
        self.epoch_system_ms = prev_epoch_ms;
        Ok(CalvinResolvedPart {
            part: resolved?,
            reply: Some(reply),
        })
    }

    /// Resolve the slice staged under `(epoch, position)` in one part, and
    /// decode it: the encoded record of its lists and the staged reply.
    #[cfg(test)]
    pub(in crate::data::executor) fn calvin_resolve_whole(
        &mut self,
        task: &ExecutionTask,
        epoch: u64,
        position: u32,
    ) -> Result<WholeResolved, ErrorCode> {
        let answer = self.calvin_resolve_part(
            task,
            CalvinPartRequest {
                epoch,
                position,
                part: 0,
                max_part_bytes: u64::MAX,
            },
        )?;
        if !answer.part.done {
            return Err(ErrorCode::Internal {
                detail: "a one-part resolve answered more parts".into(),
            });
        }
        let record = crate::wal::redo::frame::lists_record(&answer.part.bytes)?;
        let reply = answer.reply.ok_or_else(|| ErrorCode::Internal {
            detail: "part 0 carries no reply".into(),
        })?;
        Ok(WholeResolved {
            redo: record.to_bytes()?,
            reply,
        })
    }
}

/// A slice resolved in one part, as a test installs it.
#[cfg(test)]
pub(in crate::data::executor) struct WholeResolved {
    /// The encoded redo record of the slice's lists.
    pub redo: Vec<u8>,
    pub reply: CalvinReplySpec,
}

#[cfg(test)]
#[path = "calvin_resolve_tests.rs"]
mod tests;
