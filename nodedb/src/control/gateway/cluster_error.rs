// SPDX-License-Identifier: BUSL-1.1

//! Map a remote node's [`TypedClusterError`], and a failed send to it, to
//! the gateway's [`Error`].

use nodedb_cluster::ClusterError;
use nodedb_cluster::rpc_codec::TypedClusterError;

use crate::Error;
use crate::types::VShardId;

/// Map a [`TypedClusterError`] to an internal [`Error`].
///
/// `NotLeader` is mapped such that the gateway retry loop can extract the
/// hinted leader from `Error::NotLeader.leader_node` and update the routing
/// table before the next attempt.
pub(super) fn map_typed_cluster_error(err: TypedClusterError, vshard_id: u64) -> Error {
    match err {
        TypedClusterError::NotLeader {
            leader_node_id,
            leader_addr,
            term,
            ..
        } => Error::NotLeader {
            vshard_id: VShardId::new((vshard_id % VShardId::COUNT as u64) as u32),
            leader_node: leader_node_id.unwrap_or(0),
            leader_addr: leader_addr.unwrap_or_default(),
            leader_term: term,
        },
        TypedClusterError::DescriptorMismatch {
            collection,
            expected_version,
            actual_version,
        } => {
            // A repeating mismatch means the planner and leaseholder disagree
            // persistently — a bug, not the transient race the retry assumes.
            tracing::debug!(
                %collection,
                expected_version,
                actual_version,
                "gateway: descriptor version mismatch at leaseholder"
            );
            Error::RetryableSchemaChanged {
                descriptor: collection,
            }
        }
        TypedClusterError::DeadlineExceeded { elapsed_ms } => {
            tracing::warn!(
                elapsed_ms,
                "gateway: a remote node reported the request's deadline exceeded"
            );
            Error::DeadlineExceeded {
                request_id: crate::types::RequestId::new(0),
            }
        }
        // Remote Data-Plane verdict: keep the code so the client sees the
        // SQLSTATE local execution renders, not a generic internal error.
        TypedClusterError::DataPlane { code } => Error::DataPlane(code.into()),
        // Remote constraint refusal: keep the kind so the client sees 23502
        // vs 23505, exactly as a local refusal on this node renders.
        TypedClusterError::RejectedConstraint {
            collection,
            constraint,
            detail,
        } => Error::RejectedConstraint {
            collection,
            constraint,
            detail,
        },
        // A numeric class crosses as `Error::RemoteTyped`, so the client sees
        // the SQLSTATE the executing node gave it. Only a code of 0 (no class)
        // decodes as `Error::Internal`.
        internal @ TypedClusterError::Internal { .. } => Error::from(internal),
        // A Calvin abort keeps the error a local submit returns.
        aborted @ TypedClusterError::CalvinAborted { .. } => Error::from(aborted),
    }
}

/// One `ExecuteRequest` or `ExecuteStreamRequest` send, as its failure
/// mapping needs it.
#[derive(Debug, Clone, Copy)]
pub(super) struct RemoteSend {
    pub node_id: u64,
    pub vshard_id: u64,
    /// A second run of the plan is harmless: the plan only reads.
    pub resend_safe: bool,
    /// The statement's deadline for this send.
    pub deadline: tokio::time::Instant,
}

/// The error of a failed `ExecuteRequest` or `ExecuteStreamRequest` send.
///
/// A request the target never received, and a lost answer to a read, retry as
/// `NotLeader` with `leader_node = 0`. The unreachable node is then not kept as
/// leader, and the next try routes locally to the real leader.
///
/// These end the statement as `DeadlineExceeded` instead:
/// - a lost answer to any other plan: it can have run, and a second send
///   would run it again;
/// - a lost answer once the deadline passed: the wait used the whole budget,
///   and no retry has time left;
/// - a `ShardTimeout`: the wait used the whole budget.
pub(super) fn send_error(e: ClusterError, send: &RemoteSend) -> Error {
    if matches!(e, ClusterError::ShardTimeout { .. }) {
        return deadline_exceeded(send, &e);
    }
    if e.is_lost_answer() && (!send.resend_safe || tokio::time::Instant::now() >= send.deadline) {
        return deadline_exceeded(send, &e);
    }
    Error::NotLeader {
        vshard_id: VShardId::new((send.vshard_id % VShardId::COUNT as u64) as u32),
        leader_node: 0,
        leader_addr: format!("node-{} (transport error: {e})", send.node_id),
        leader_term: 0,
    }
}

/// The error of a remote execute whose reply wait expired.
///
/// The wait covers the statement's whole remaining budget plus the reply
/// margin, so no retry has time left: the statement ends as `DeadlineExceeded`.
pub(super) fn reply_wait_expired(send: &RemoteSend, reply_wait: std::time::Duration) -> Error {
    let timed_out = ClusterError::ShardTimeout {
        vshard_id: (send.vshard_id % VShardId::COUNT as u64) as u32,
        elapsed_ms: u64::try_from(reply_wait.as_millis()).unwrap_or(u64::MAX),
    };
    deadline_exceeded(send, &timed_out)
}

fn deadline_exceeded(send: &RemoteSend, cause: &ClusterError) -> Error {
    tracing::warn!(
        node_id = send.node_id,
        vshard_id = send.vshard_id,
        error = %cause,
        "gateway: a remote execute ended with no answer within the statement budget"
    );
    Error::DeadlineExceeded {
        request_id: crate::types::RequestId::new(0),
    }
}

#[cfg(test)]
#[path = "cluster_error_tests.rs"]
mod tests;
