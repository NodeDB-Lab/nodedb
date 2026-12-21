// SPDX-License-Identifier: BUSL-1.1

//! KV writes from a Lite KV push, behind the sync idempotency gate.
//!
//! A pushed put or delete runs the same handler a SQL write runs. The gate
//! wraps it:
//! - a frame the gate holds back (duplicate, fenced epoch, sequence gap)
//!   applies nothing and answers `SyncNotApplied`, so the funnel cancels the
//!   frame's records and restart replay never applies them;
//! - an applied frame advances the stream's mark and answers the gate's ack
//!   payload;
//! - a frame the row-level-security write policy refuses advances the mark
//!   and answers `SyncRejected`, so the producer's next frame is not a gap.

use nodedb_types::sync::wire::{AckStatus, SyncProvenance};

use super::types::{KvDeleteParams, KvWriteParams};
use crate::bridge::envelope::{ErrorCode, Response, Status, SyncHold};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::sync_gate::SyncAdmit;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Run a pushed KV put behind the sync gate.
    pub(in crate::data::executor) fn execute_kv_sync_put(
        &mut self,
        task: &ExecutionTask,
        params: KvWriteParams<'_>,
        prov: &SyncProvenance,
    ) -> Response {
        if let Some(held) = self.kv_sync_hold(task, prov) {
            return held;
        }
        if let Err(response) = self.apply_kv_put_mutation(task, &params) {
            return self.kv_sync_outcome_for(task, response, params.collection, prov);
        }
        // Post-mutation write tracking errors are non-terminal and leave `prov.seq` unconsumed.
        if let Err(e) =
            self.note_kv_write(task, params.did, params.tid, params.collection, params.key)
        {
            return self.response_error(task, e);
        }
        self.sync_commit(prov);
        self.sync_ack_response(task, AckStatus::Applied, prov.seq)
    }

    /// Run a pushed KV delete behind the sync gate.
    pub(in crate::data::executor) fn execute_kv_sync_delete(
        &mut self,
        task: &ExecutionTask,
        params: KvDeleteParams<'_>,
        prov: &SyncProvenance,
    ) -> Response {
        if let Some(held) = self.kv_sync_hold(task, prov) {
            return held;
        }
        let collection = params.collection;
        let response = self.execute_kv_delete(task, params);
        self.kv_sync_outcome_for(task, response, collection, prov)
    }

    /// The `SyncNotApplied` response for a frame the gate holds back, or
    /// `None` when the frame is admitted.
    pub(in crate::data::executor) fn kv_sync_hold(
        &mut self,
        task: &ExecutionTask,
        prov: &SyncProvenance,
    ) -> Option<Response> {
        let hold = match self.sync_admit(prov) {
            SyncAdmit::Apply => return None,
            SyncAdmit::Duplicate => SyncHold::Duplicate,
            SyncAdmit::Fenced => SyncHold::Fenced,
            SyncAdmit::Gap { expected } => SyncHold::Gap { expected },
        };
        let applied_seq = self.sync_hwm_value(prov.producer_id, prov.stream_id);
        Some(self.response_error(task, ErrorCode::SyncNotApplied { hold, applied_seq }))
    }

    /// Turn a pre-mutation KV handler error or OK response into the sync outcome.
    pub(in crate::data::executor) fn kv_sync_outcome_for(
        &mut self,
        task: &ExecutionTask,
        response: Response,
        collection: &str,
        prov: &SyncProvenance,
    ) -> Response {
        match response.status {
            Status::Ok | Status::Partial | Status::NotFound => {
                self.sync_commit(prov);
                self.sync_ack_response(task, AckStatus::Applied, prov.seq)
            }
            Status::Error => self.sync_refuse_or_response(task, response, collection, Some(prov)),
        }
    }
}

#[cfg(test)]
#[path = "sync_write_tests.rs"]
mod tests;
