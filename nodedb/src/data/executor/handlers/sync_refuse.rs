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
mod tests {
    use std::time::{Duration, Instant};

    use nodedb_bridge::buffer::RingBuffer;
    use nodedb_physical::physical_plan::MetaOp;
    use nodedb_types::sync::wire::{AckStatus, SyncAckResult, SyncOutcome};

    use super::*;
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Priority, Request, Status};
    use crate::types::{DatabaseId, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

    fn make_core() -> (CoreLoop, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("CoreLoop::open");
        (core, dir)
    }

    fn provenance(seq: u64) -> SyncProvenance {
        SyncProvenance {
            producer_id: 7,
            epoch: 1,
            stream_id: 3,
            seq,
        }
    }

    fn make_task(seq: u64) -> ExecutionTask {
        ExecutionTask::new(Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan: PhysicalPlan::Meta(MetaOp::SyncRefuse {
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
                provenance: provenance(seq),
                violation: ViolationType::PermissionDenied,
            }),
            deadline: Instant::now() + Duration::from_secs(5),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: crate::event::EventSource::CrdtSync,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: None,
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: crate::bridge::envelope::Admission::Exempt(
                crate::bridge::envelope::ExemptReason::Read,
            ),
        })
    }

    /// The refused frame consumes its sequence, so the next frame is in order.
    #[test]
    fn a_fresh_frame_is_rejected_and_consumes_its_sequence() {
        let (mut core, _dir) = make_core();
        let task = make_task(1);

        let response =
            core.execute_sync_refuse(&task, &provenance(1), &ViolationType::PermissionDenied);

        assert_eq!(response.status, Status::Error);
        match response.error_code.as_deref() {
            Some(ErrorCode::SyncRejected {
                violation,
                applied_seq,
                provenance: refused,
            }) => {
                assert_eq!(violation, &ViolationType::PermissionDenied);
                assert_eq!(*applied_seq, 1);
                assert_eq!(refused, &provenance(1));
            }
            other => panic!("expected SyncRejected, got {other:?}"),
        }
        assert_eq!(core.sync_hwm_value(7, 3), 1);
        assert_eq!(
            core.sync_classify(&provenance(2)),
            SyncAdmit::Apply,
            "the frame after the refused one is in order"
        );
    }

    /// A refusal of a frame the gate already consumed reports a duplicate.
    #[test]
    fn a_consumed_frame_answers_duplicate_and_moves_nothing() {
        let (mut core, _dir) = make_core();
        let task = make_task(1);
        core.execute_sync_refuse(&task, &provenance(1), &ViolationType::PermissionDenied);

        let response =
            core.execute_sync_refuse(&task, &provenance(1), &ViolationType::PermissionDenied);

        assert_eq!(response.status, Status::Ok);
        let ack: SyncAckResult =
            zerompk::from_msgpack(&response.payload).expect("decode SyncAckResult");
        assert_eq!(ack.outcome, SyncOutcome::Ack(AckStatus::Duplicate));
        assert_eq!(ack.applied_seq, 1);
        assert_eq!(core.sync_hwm_value(7, 3), 1);
    }

    /// A frame ahead of the stream holds the mark, as an ingest does.
    #[test]
    fn a_gapped_frame_answers_gap_and_moves_nothing() {
        let (mut core, _dir) = make_core();
        let task = make_task(4);

        let response =
            core.execute_sync_refuse(&task, &provenance(4), &ViolationType::PermissionDenied);

        assert_eq!(response.status, Status::Ok);
        let ack: SyncAckResult =
            zerompk::from_msgpack(&response.payload).expect("decode SyncAckResult");
        assert_eq!(
            ack.outcome,
            SyncOutcome::Ack(AckStatus::Gap { expected: 1 })
        );
        assert_eq!(core.sync_hwm_value(7, 3), 0);
    }
}
