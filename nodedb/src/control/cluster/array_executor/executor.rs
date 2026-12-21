// SPDX-License-Identifier: BUSL-1.1

//! The `DataPlaneArrayExecutor` type and its shared SPSC dispatch scaffolding.

use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_array::types::ArrayId;
use nodedb_cluster::error::{ClusterError, Result};
use nodedb_cluster::rpc_codec::DataPlaneErrorCode;

use super::refusal::execution_error;
use crate::bridge::envelope::{Priority, Request, Response};
use crate::control::cluster::linearizable_read::{
    StatementDeadline, confirm_linearizable_read, groups_of_vshards,
};
use crate::control::server::shared::write_admission::plan_is_write;
use crate::control::state::SharedState;
use crate::event::types::EventSource;
use crate::types::{ReadConsistency, RequestId, TraceId, TxnId, VShardId};
use nodedb_physical::physical_plan::PhysicalPlan;

/// Timeout for a single shard-side array operation dispatched through the
/// local SPSC bridge. This bounds how long the cluster handler waits for the
/// Data Plane to respond before returning an error to the coordinator.
const LOCAL_DISPATCH_TIMEOUT: Duration = Duration::from_secs(30);

/// Concrete implementation of `ArrayLocalExecutor` backed by the local Data Plane.
///
/// Holds a reference to `SharedState` so it can dispatch `PhysicalPlan::Array`
/// variants through the SPSC bridge and await their responses via the
/// `RequestTracker`.
pub struct DataPlaneArrayExecutor {
    pub(super) state: Arc<SharedState>,
}

impl DataPlaneArrayExecutor {
    /// Construct an executor backed by the given shared state.
    pub fn new(state: Arc<SharedState>) -> Self {
        Self { state }
    }

    /// Dispatch a `PhysicalPlan` through the local SPSC bridge and await the
    /// single (non-streaming) response.
    ///
    /// `txn_id` is the reading transaction's id for read-your-own-writes
    /// against this shard's staging overlay. `None` for an autocommit read
    /// and for every write: a cluster array write is never inside a
    /// transaction block, where it is staged per shard instead.
    pub(super) async fn dispatch_and_await(
        &self,
        array_id: &ArrayId,
        local_vshard_id: VShardId,
        plan: PhysicalPlan,
        txn_id: Option<TxnId>,
    ) -> Result<Response> {
        // Array reads have no weaker consistency: a shard read confirms its
        // group on this node before it reads. A read pinned to a marked cut
        // then waits until this node installed the cut
        // (`read_cut::wait`), so every shard reads one cut.
        if !plan_is_write(&plan) {
            let deadline = StatementDeadline::of_statement(&self.state);
            let groups = groups_of_vshards(&self.state, [local_vshard_id.as_u32()])
                .map_err(|e| execution_error("array read confirmation", e))?;
            confirm_linearizable_read(&self.state, &groups, deadline)
                .await
                .map_err(|e| execution_error("array read confirmation", e))?;
            crate::control::read_cut::await_read_cut(&self.state, &plan, &groups, deadline)
                .await
                .map_err(|e| execution_error("array read cut", e))?;
        }
        let request_id = self.state.next_request_id();
        let request = local_request(request_id, array_id, local_vshard_id, plan, txn_id);

        let mut rx = self.state.tracker.register(request_id);

        // A shard fan-out sends one request per shard, which can exceed the
        // tenant's in-flight cap: each request waits for a freed slot until
        // its deadline instead of refusing the statement.
        let dispatch_result = crate::control::server::dispatch_utils::dispatch_when_capacity_frees(
            &self.state,
            request,
            None,
        )
        .await;

        // A dispatch refusal, such as a capacity limit past the deadline,
        // keeps its own class.
        if let Err(e) = dispatch_result {
            return Err(execution_error("array executor dispatch", e));
        }

        await_local_response(rx.recv()).await
    }
}

/// Await the local Data Plane's response. A timeout is the typed
/// `DeadlineExceeded` verdict, which the coordinator renders as `57014`.
async fn await_local_response(
    rx: impl std::future::Future<Output = Option<Response>>,
) -> Result<Response> {
    match tokio::time::timeout(LOCAL_DISPATCH_TIMEOUT, rx).await {
        Ok(Some(resp)) => Ok(resp),
        Ok(None) => Err(ClusterError::Storage {
            detail: "array executor: response channel closed".into(),
        }),
        Err(_) => Err(ClusterError::DataPlane {
            code: DataPlaneErrorCode::DeadlineExceeded,
        }),
    }
}

/// Build the local bridge request from the decoded array identity. The wire
/// requests carry no independent tenant/database envelope, so deriving both
/// fields from this one canonical identity prevents same-name arrays in
/// different scopes from being redirected into a default namespace.
fn local_request(
    request_id: RequestId,
    array_id: &ArrayId,
    local_vshard_id: VShardId,
    plan: PhysicalPlan,
    txn_id: Option<TxnId>,
) -> Request {
    Request {
        request_id,
        tenant_id: array_id.tenant_id,
        database_id: array_id.database_id,
        vshard_id: local_vshard_id,
        // A leg another node forwarded carries no client connection.
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
        deadline: Instant::now() + LOCAL_DISPATCH_TIMEOUT,
        priority: Priority::Normal,
        trace_id: TraceId::generate(),
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: crate::bridge::envelope::Admission::Exempt(
            crate::bridge::envelope::ExemptReason::AlreadyOrdered,
        ),
    }
}

#[cfg(test)]
#[path = "executor_tests.rs"]
mod tests;
