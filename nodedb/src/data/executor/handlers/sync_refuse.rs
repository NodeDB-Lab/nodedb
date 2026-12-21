// SPDX-License-Identifier: BUSL-1.1

//! `MetaOp::SyncRefuse`: consume the sequence of a sync frame the Control
//! Plane refused before it reached this core.
//!
//! The frame takes the gate path a Data-Plane refusal takes. A fresh in-order
//! frame advances its stream mark and answers `SyncRejected`. The Control
//! Plane then journals the mark in a `SyncSeqAdvance` record, so restart
//! replay restores it. A duplicate, gapped or fenced frame answers its gate
//! status and moves nothing.

use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncProvenance;

use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::sync_gate::{SyncAdmit, ack_status_from_admit};
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Handle `MetaOp::SyncRefuse` for the frame `provenance` names.
    pub(in crate::data::executor) fn execute_sync_refuse(
        &mut self,
        task: &ExecutionTask,
        provenance: &SyncProvenance,
        violation: &ViolationType,
    ) -> Response {
        match self.sync_admit(provenance) {
            SyncAdmit::Apply => self.sync_reject_response(task, violation.clone(), provenance),
            admit @ (SyncAdmit::Duplicate | SyncAdmit::Fenced | SyncAdmit::Gap { .. }) => {
                let applied_seq = self.sync_hwm_value(provenance.producer_id, provenance.stream_id);
                self.sync_ack_response(task, ack_status_from_admit(&admit), applied_seq)
            }
        }
    }
}

#[cfg(test)]
#[path = "sync_refuse_tests.rs"]
mod tests;
