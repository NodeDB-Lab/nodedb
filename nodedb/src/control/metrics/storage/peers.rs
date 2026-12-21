// SPDX-License-Identifier: BUSL-1.1

//! The peers a storage round asks, and the request that asks them.
//!
//! A round asks every peer that can lead a Raft group: active and draining
//! nodes. The requests run in parallel, each under its own timeout. A peer
//! that errors is skipped for the round, and the others still count.

use std::time::{Duration, Instant};

use futures::future::join_all;
use nodedb_cluster::storage_share::{
    StorageShareRequest, StorageShareResponse, decode_response, encode_request,
};
use nodedb_cluster::wire::{VShardEnvelope, VShardMessageType};
use nodedb_cluster::{NexarTransport, NodeState, RaftRpc};

use crate::control::state::SharedState;

use super::share_wire::share_from_wire;
use super::shares::StorageShare;

/// Who this node shares the cluster with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Membership {
    /// No cluster routing, or a topology of this node alone.
    Alone,
    /// The peers to ask.
    Peers {
        /// Every peer that can lead a group: active and draining nodes.
        asked: Vec<u64>,
        /// The active peers. A round is complete when each one reported.
        required: Vec<u64>,
    },
    /// Cluster routing with no topology, or a topology without this node:
    /// the peers are not known.
    Unknown,
}

/// The membership of this node now. The topology guard drops on return.
pub fn membership(state: &SharedState) -> Membership {
    if state.cluster_routing.is_none() {
        return Membership::Alone;
    }
    let Some(topology) = state.cluster_topology.as_ref() else {
        return Membership::Unknown;
    };
    let topology = topology.read().unwrap_or_else(|p| p.into_inner());
    if !topology.contains(state.node_id) {
        return Membership::Unknown;
    }
    let mut asked = Vec::new();
    let mut required = Vec::new();
    for node in topology.all_nodes() {
        if node.node_id == state.node_id {
            continue;
        }
        match node.state {
            NodeState::Active => {
                asked.push(node.node_id);
                required.push(node.node_id);
            }
            NodeState::Draining => asked.push(node.node_id),
            NodeState::Joining | NodeState::Learner | NodeState::Decommissioned => {}
        }
    }
    if asked.is_empty() {
        return Membership::Alone;
    }
    asked.sort_unstable();
    required.sort_unstable();
    Membership::Peers { asked, required }
}

/// Ask every node of `peers` for its latest share, in parallel. Each answer
/// is `Ok(None)` when the peer has not sampled yet.
pub async fn fetch_peer_shares(
    state: &SharedState,
    peers: &[u64],
    timeout: Duration,
) -> Vec<(u64, crate::Result<Option<StorageShare>>)> {
    let Some(transport) = state.cluster_transport.as_ref() else {
        return peers
            .iter()
            .map(|peer| {
                let error = crate::Error::Dispatch {
                    detail: format!(
                        "storage share of node {peer}: this node has no cluster transport"
                    ),
                };
                (*peer, Err(error))
            })
            .collect();
    };
    let asks = peers.iter().map(|peer| async move {
        (
            *peer,
            fetch_one(transport, state.node_id, *peer, timeout).await,
        )
    });
    join_all(asks).await
}

async fn fetch_one(
    transport: &NexarTransport,
    node_id: u64,
    peer: u64,
    timeout: Duration,
) -> crate::Result<Option<StorageShare>> {
    let payload = encode_request(&StorageShareRequest {}).map_err(|e| codec(peer, &e))?;
    let envelope = VShardEnvelope::new(
        VShardMessageType::StorageShareRequest,
        node_id,
        peer,
        0,
        payload,
    );
    let rpc = RaftRpc::VShardEnvelope(envelope.to_bytes());
    let answer = tokio::time::timeout(
        timeout,
        transport.send_rpc_with_read_timeout(peer, rpc, timeout),
    )
    .await
    .map_err(|_| crate::Error::Dispatch {
        detail: format!(
            "storage share of node {peer}: no answer within {} ms",
            timeout.as_millis()
        ),
    })?
    .map_err(|e| crate::Error::Dispatch {
        detail: format!("storage share of node {peer}: {e}"),
    })?;
    let received_at = Instant::now();
    let bytes = match answer {
        RaftRpc::VShardEnvelope(bytes) => bytes,
        RaftRpc::VShardRefusal(refusal) => {
            let error = nodedb_cluster::error::ClusterError::from(refusal.error);
            return Err(crate::Error::Dispatch {
                detail: format!("storage share of node {peer}: refused: {error}"),
            });
        }
        other => {
            return Err(crate::Error::Codec {
                detail: format!("storage share of node {peer}: unexpected answer {other:?}"),
            });
        }
    };
    let reply = VShardEnvelope::from_bytes(&bytes).ok_or_else(|| crate::Error::Codec {
        detail: format!("storage share of node {peer}: the answer is not a vShard envelope"),
    })?;
    if reply.msg_type != VShardMessageType::StorageShareResponse {
        return Err(crate::Error::Codec {
            detail: format!(
                "storage share of node {peer}: answer type {:?}, expected StorageShareResponse",
                reply.msg_type
            ),
        });
    }
    let response = decode_response(&reply.payload).map_err(|e| codec(peer, &e))?;
    accept(peer, response, received_at)
}

/// The share of `response`, which node `peer` sent. An answer that names
/// another node is refused, so one node's share never stands for another's.
fn accept(
    peer: u64,
    response: StorageShareResponse,
    received_at: Instant,
) -> crate::Result<Option<StorageShare>> {
    if response.node_id != peer {
        return Err(crate::Error::Codec {
            detail: format!(
                "storage share of node {peer}: the answer names node {}",
                response.node_id
            ),
        });
    }
    Ok(response
        .sample
        .map(|sample| share_from_wire(sample, received_at)))
}

fn codec(peer: u64, error: &nodedb_cluster::error::ClusterError) -> crate::Error {
    crate::Error::Codec {
        detail: format!("storage share of node {peer}: {error}"),
    }
}

#[cfg(test)]
#[path = "peers_tests.rs"]
mod tests;
