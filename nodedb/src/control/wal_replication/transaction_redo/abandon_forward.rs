// SPDX-License-Identifier: BUSL-1.1

//! Forward a stream abandon to a data group this node no longer replicates.
//!
//! A node that leaves a group can still owe the group an abandon. It has no
//! replica to propose on and applies no entry of the group, so it hands the
//! entry to the group's leader. The leader's acceptance ends this node's
//! part, before the entry commits. A new leader can overwrite the entry. Its
//! term closes a stream opened in an earlier term. A first chunk that lands
//! in the new term itself opens the stream until the next term.

use std::collections::{BTreeSet, VecDeque};
use std::time::Duration;

use nodedb_cluster::rpc_codec::{DataProposeRequest, DataProposeResponse, ProposeTarget, RaftRpc};

use crate::control::cluster::warm_peers::register_peers_from_topology;
use crate::control::security::auth_fence::cluster::{group_of_vshard, hosts_group};
use crate::control::state::SharedState;
use crate::control::wal_replication::ReplicatedEntry;
use crate::control::wal_replication::propose::stamp_catalog_reads;
use crate::types::VShardId;

use super::abandon_forward_error::{AbandonNotTaken, MemberError, OfferError};

/// How long one member gets to answer. A member that is down leaves time to
/// ask the next one within the attempt.
const MEMBER_BUDGET: Duration = Duration::from_secs(2);

/// The data group of `vshard_id`, when this node's routing table places the
/// group on other nodes only.
pub(super) fn group_hosted_elsewhere(state: &SharedState, vshard_id: VShardId) -> Option<u64> {
    let group_id = group_of_vshard(state, vshard_id.as_u32()).ok()?;
    (!hosts_group(state, group_id)).then_some(group_id)
}

/// Hand `entry` to the leader of `group_id`. Returns once a leader took it,
/// or with an error when no member did before `deadline`.
pub(super) async fn forward_to_leader(
    state: &SharedState,
    group_id: u64,
    mut entry: ReplicatedEntry,
    deadline: tokio::time::Instant,
) -> crate::Result<()> {
    let Some(transport) = state.cluster_transport.as_ref() else {
        return Err(crate::Error::Internal {
            detail: format!("redo stream abandon for raft group {group_id}: no cluster transport"),
        });
    };
    entry.write_hlc = state.hlc_clock.now().wall_ns;
    stamp_catalog_reads(state, &mut entry)?;
    let vshard_id = entry.vshard_id;
    let bytes = entry.encode()?;
    let members = members_leader_first(state, group_id);
    register_peers_from_topology(state, transport, &members.iter().copied().collect());
    let taken = offer(members, state.node_id, |member| {
        let rpc = RaftRpc::DataProposeRequest(DataProposeRequest {
            target: ProposeTarget::VShard {
                vshard_id,
                deadline_remaining_ms: MEMBER_BUDGET.as_millis() as u64,
            },
            bytes: bytes.clone(),
        });
        async move {
            register_peers_from_topology(state, transport, &BTreeSet::from([member]));
            let answer = tokio::time::timeout(
                MEMBER_BUDGET,
                transport.send_rpc_with_read_timeout(member, rpc, MEMBER_BUDGET),
            )
            .await;
            match answer {
                Ok(Ok(RaftRpc::DataProposeResponse(response))) => Ok(response),
                Ok(Ok(other)) => Err(MemberError::UnexpectedReply {
                    reply: format!("{other:?}"),
                }),
                Ok(Err(error)) => Err(error.into()),
                Err(_) => Err(MemberError::TimedOut),
            }
        }
    });
    let source = match tokio::time::timeout_at(deadline, taken).await {
        Ok(Ok(())) => return Ok(()),
        Ok(Err(refusal)) => refusal,
        Err(_) => OfferError::OutOfTime,
    };
    Err(AbandonNotTaken { group_id, source }.into())
}

/// The voters of `group_id` in this node's routing table, the leader it
/// knows first.
fn members_leader_first(state: &SharedState, group_id: u64) -> Vec<u64> {
    let Some(routing) = state.cluster_routing.as_ref() else {
        return Vec::new();
    };
    let routing = routing.read().unwrap_or_else(|p| p.into_inner());
    let Some(info) = routing.group_info(group_id) else {
        return Vec::new();
    };
    let mut members = info.members.clone();
    if info.leader != 0 {
        members.retain(|member| *member != info.leader);
        members.insert(0, info.leader);
    }
    members
}

/// Ask `members` in order until one takes the entry. A refusal that names a
/// leader puts that leader next. Each node is asked once, and `own` never.
/// The error is the last refusal.
async fn offer<F, Fut>(members: Vec<u64>, own: u64, mut send: F) -> Result<(), OfferError>
where
    F: FnMut(u64) -> Fut,
    Fut: Future<Output = Result<DataProposeResponse, MemberError>>,
{
    let mut next = VecDeque::from(members);
    let mut asked = BTreeSet::from([own]);
    let mut refusal = OfferError::NoOtherMember;
    while let Some(member) = next.pop_front() {
        if !asked.insert(member) {
            continue;
        }
        match send(member).await {
            Ok(response) if response.success => return Ok(()),
            Ok(response) => {
                if let Some(leader) = response.leader_hint {
                    next.push_front(leader);
                }
                refusal = OfferError::Refused {
                    member,
                    message: response.error_message,
                };
            }
            Err(source) => refusal = OfferError::Unreachable { member, source },
        }
    }
    Err(refusal)
}

#[cfg(test)]
#[path = "abandon_forward_tests.rs"]
mod tests;
