use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request};
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TraceId, VShardId};
use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::GraphOp;
use std::time::{Duration, Instant};

pub struct CoreHarness {
    pub core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

pub fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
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
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

/// A task carrying `wal_lsn` so the edge handlers advance the watermark to
/// it — the LSN the emitted CDC event then carries. The `plan` field is
/// unused by the edge handlers (they take params directly).
pub fn make_task_with_lsn(lsn: u64) -> crate::data::executor::task::ExecutionTask {
    crate::data::executor::task::ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Graph(GraphOp::Neighbors {
            node_id: "x".to_string(),
            edge_labels: Vec::new(),
            direction: nodedb_graph::Direction::Out,
            rls_filters: Vec::new(),
            collection: None,
            scope: nodedb_physical::physical_plan::GraphReadScope::default(),
        }),
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: Some(Lsn::new(lsn)),
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

/// Extract the `affected` count a successful edge write's payload carries.
pub fn affected_count(resp: &crate::bridge::envelope::Response) -> u64 {
    crate::control::server::shared::sql::staging_predicates::require_affected_count(
        resp.payload.as_bytes(),
    )
    .expect("edge write response must carry an affected count")
}
