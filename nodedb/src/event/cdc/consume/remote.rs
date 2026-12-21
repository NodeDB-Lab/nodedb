// SPDX-License-Identifier: BUSL-1.1

//! Forward a partition read to a node that holds a replica of it.
//!
//! The request is a typed Control-Plane operation over the authenticated
//! cluster RPC transport. It carries the caller's committed cursor. The
//! receiving node reads its local buffer after that cursor, and every replica
//! positions events alike, so the cursor means the same on both nodes.

use std::collections::HashSet;
use std::sync::Arc;

use nodedb_cluster::rpc_codec::{ExecuteRequest, ExecuteResponse, RaftRpc};
use nodedb_physical::physical_plan::{
    ClusterEventOp, MAX_REMOTE_CDC_COMMITTED_OFFSETS, PhysicalPlan, wire as plan_wire,
};

use crate::control::server::shared::ddl::neutral::consumer_group::identity::canonical_stream_name;
use crate::control::state::SharedState;
use crate::event::cdc::event::CdcEvent;
use crate::event::cdc::offset::CdcOffset;

use super::error::ConsumeError;
use super::params::{ConsumeParams, ConsumeResult, batch_tails};

/// What a node answers to a forwarded consume.
#[derive(Debug, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub enum RemoteConsumeReply {
    Events(Vec<CdcEvent>),
    /// The caller's cursor lies below the events the node holds.
    OutOfRange {
        partition_id: u32,
        available_from: CdcOffset,
    },
}

impl RemoteConsumeReply {
    /// The reply for a local consume outcome. `Err` is an error the caller
    /// cannot act on as a typed reply.
    pub fn from_result(result: Result<ConsumeResult, ConsumeError>) -> Result<Self, ConsumeError> {
        match result {
            Ok(result) => Ok(Self::Events(
                result
                    .events
                    .iter()
                    .map(|event| event.as_ref().clone())
                    .collect(),
            )),
            Err(ConsumeError::OffsetOutOfRange {
                partition_id,
                available_from,
            }) => Ok(Self::OutOfRange {
                partition_id,
                available_from,
            }),
            // A node that has buffered no event of the stream yet holds none
            // after any cursor.
            Err(ConsumeError::BufferEmpty(_)) => Ok(Self::Events(Vec::new())),
            Err(error) => Err(error),
        }
    }
}

/// The node to forward a read of `partition_id` to, when this node holds no
/// voting replica of the partition's data group. `None` on every voting
/// replica, which serves the read from its own buffer, and for a partition
/// the routing names no group for.
pub(super) fn remote_partition_leader(
    state: &SharedState,
    partition_id: u32,
) -> Result<Option<u64>, ConsumeError> {
    let Some(members) = partition_members(state, partition_id)? else {
        return Ok(None);
    };
    if members.voters.contains(&state.node_id) {
        return Ok(None);
    }
    Ok(match members.leader {
        0 => members.voters.first().copied(),
        leader => Some(leader),
    })
}

/// Another voting replica of `partition_id`, the leader first, for a read
/// this node cannot serve. `None` when this node is the only one.
pub(super) fn other_replica(
    state: &SharedState,
    partition_id: u32,
) -> Result<Option<u64>, ConsumeError> {
    let Some(members) = partition_members(state, partition_id)? else {
        return Ok(None);
    };
    if members.leader != 0 && members.leader != state.node_id {
        return Ok(Some(members.leader));
    }
    Ok(members
        .voters
        .into_iter()
        .find(|node| *node != state.node_id))
}

/// A voting replica of `partition_id` other than `excluded` and this node,
/// the leader first. `None` when no such replica exists.
pub(super) fn replica_other_than(
    state: &SharedState,
    partition_id: u32,
    excluded: u64,
) -> Result<Option<u64>, ConsumeError> {
    let Some(members) = partition_members(state, partition_id)? else {
        return Ok(None);
    };
    let eligible = |node: &u64| *node != excluded && *node != state.node_id;
    if members.leader != 0 && eligible(&members.leader) {
        return Ok(Some(members.leader));
    }
    Ok(members.voters.into_iter().find(eligible))
}

struct PartitionMembers {
    leader: u64,
    voters: Vec<u64>,
}

/// The replicas of `partition_id`'s data group. `None` when the routing
/// names no group for it. A node whose routing is not wired yet refuses.
fn partition_members(
    state: &SharedState,
    partition_id: u32,
) -> Result<Option<PartitionMembers>, ConsumeError> {
    let routing_lock = state
        .cluster_routing
        .as_ref()
        .ok_or(ConsumeError::NoClusterRouting)?;
    let routing = routing_lock.read().unwrap_or_else(|p| p.into_inner());
    let Ok(group_id) = routing.group_for_vshard(partition_id) else {
        return Ok(None);
    };
    Ok(routing.group_info(group_id).map(|group| PartitionMembers {
        leader: group.leader,
        voters: group.members.clone(),
    }))
}

fn build_consume_plan(
    state: &SharedState,
    params: &ConsumeParams<'_>,
) -> Result<PhysicalPlan, ConsumeError> {
    let limit =
        u64::try_from(params.limit).map_err(|_| ConsumeError::InvalidLimit(params.limit))?;
    let stream_name = canonical_stream_name(
        state,
        params.database_id,
        params.tenant_id,
        params.stream_name,
    );
    let committed_offsets = match params.partition {
        Some(partition_id) => {
            let offset = state.offset_store.get_offset(
                params.database_id,
                params.tenant_id,
                &stream_name,
                params.group_name,
                partition_id,
            );
            vec![(partition_id, offset.epoch, offset.index, offset.sequence)]
        }
        None => state
            .offset_store
            .get_all_offsets(
                params.database_id,
                params.tenant_id,
                &stream_name,
                params.group_name,
            )
            .into_iter()
            .map(|offset| {
                (
                    offset.partition_id,
                    offset.committed_offset.epoch,
                    offset.committed_offset.index,
                    offset.committed_offset.sequence,
                )
            })
            .collect(),
    };
    if committed_offsets.len() > MAX_REMOTE_CDC_COMMITTED_OFFSETS {
        return Err(ConsumeError::InvalidRemoteOffsets(
            "too many committed partition offsets",
        ));
    }
    Ok(PhysicalPlan::ClusterEvent(ClusterEventOp::ConsumeStream {
        database_id: params.database_id,
        stream_name,
        group_name: params.group_name.to_owned(),
        partition: params.partition,
        limit,
        committed_offsets,
    }))
}

/// Decode and validate caller-owned CDC offsets carried by a cluster plan,
/// as `(partition, epoch, index, sequence)`.
///
/// Duplicate partition identifiers fail closed rather than allowing the map
/// construction to silently select an arbitrary cursor.
pub fn decode_remote_committed_offsets(
    offsets: &[(u32, u64, u64, u64)],
) -> Result<Vec<(u32, CdcOffset)>, ConsumeError> {
    if offsets.len() > MAX_REMOTE_CDC_COMMITTED_OFFSETS {
        return Err(ConsumeError::InvalidRemoteOffsets(
            "too many committed partition offsets",
        ));
    }
    let mut partitions = HashSet::with_capacity(offsets.len());
    let mut decoded = Vec::with_capacity(offsets.len());
    for &(partition_id, epoch, index, sequence) in offsets {
        if !partitions.insert(partition_id) {
            return Err(ConsumeError::InvalidRemoteOffsets(
                "duplicate committed partition offset",
            ));
        }
        decoded.push((partition_id, CdcOffset::at(epoch, index, sequence)));
    }
    Ok(decoded)
}

/// Forward a consume request to a node that holds a replica of the
/// partition. A node that lacks the events below the caller's cursor answers
/// `ConsumeError::OffsetOutOfRange`.
///
/// The authenticated cluster RPC carries a typed Control-Plane operation;
/// reconstructed SQL is deliberately not used for Event-Plane routing.
pub async fn consume_remote(
    state: &SharedState,
    params: &ConsumeParams<'_>,
    leader_node: u64,
) -> Result<ConsumeResult, ConsumeError> {
    let transport = state
        .cluster_transport
        .as_ref()
        .ok_or(ConsumeError::NoClusterTransport)?;
    let plan = build_consume_plan(state, params)?;
    let plan_bytes =
        plan_wire::encode(&plan).map_err(|error| ConsumeError::RemoteError(error.to_string()))?;
    let request = RaftRpc::ExecuteRequest(ExecuteRequest {
        plan_bytes,
        tenant_id: params.tenant_id,
        database_id: params.database_id.as_u64(),
        deadline_remaining_ms: 30_000,
        trace_id: nodedb_types::TraceId::generate().0,
        descriptor_versions: Vec::new(),
        txn_id: None,
        vshard_id: None,
        read_groups: Vec::new(),
        user_roles: Vec::new(),
        // A client's consume keeps its stream on the leader.
        stream: crate::control::server::shared::session::forwarded_stream::current_on_wire(),
    });
    let response = transport
        .send_rpc(leader_node, request)
        .await
        .map_err(|error| ConsumeError::RemoteError(error.to_string()))?;
    let payload = match response {
        RaftRpc::ExecuteResponse(ExecuteResponse {
            success: true,
            payloads,
            ..
        }) => payloads.into_iter().next().ok_or_else(|| {
            ConsumeError::RemoteError("remote CDC consume returned no payload".into())
        })?,
        RaftRpc::ExecuteResponse(ExecuteResponse {
            error: Some(error), ..
        }) => return Err(ConsumeError::RemoteError(format!("{error:?}"))),
        RaftRpc::ExecuteResponse(_) => {
            return Err(ConsumeError::RemoteError(
                "remote CDC consume returned an empty error".into(),
            ));
        }
        _ => {
            return Err(ConsumeError::RemoteError(
                "remote CDC consume returned an unexpected response".into(),
            ));
        }
    };
    crate::util::bounded_msgpack::read_value(&payload)
        .map_err(|error| ConsumeError::RemoteError(error.to_string()))?;
    let events = match zerompk::from_msgpack::<RemoteConsumeReply>(&payload)
        .map_err(|error| ConsumeError::RemoteError(error.to_string()))?
    {
        RemoteConsumeReply::Events(events) => events.into_iter().map(Arc::new).collect::<Vec<_>>(),
        RemoteConsumeReply::OutOfRange {
            partition_id,
            available_from,
        } => {
            return Err(ConsumeError::OffsetOutOfRange {
                partition_id,
                available_from,
            });
        }
    };

    let partition_offsets = batch_tails(&events);
    if !partition_offsets.is_empty() {
        let stream_name = canonical_stream_name(
            state,
            params.database_id,
            params.tenant_id,
            params.stream_name,
        );
        state.offset_store.record_consumed_offsets(
            params.database_id,
            params.tenant_id,
            &stream_name,
            params.group_name,
            &partition_offsets,
        );
    }

    Ok(ConsumeResult {
        partition_offsets,
        events,
        // The remote node computed its own eviction delta and cannot return
        // it here. Zero is the conservative value, never a fabricated one.
        evicted_since_last_poll: 0,
        oldest_available_offset: CdcOffset::ZERO,
    })
}

#[cfg(test)]
#[path = "remote_tests.rs"]
mod tests;
