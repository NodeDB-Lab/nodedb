use std::sync::Mutex;

use nodedb_cluster::{ClusterError, RoutingTable};

use super::*;

fn not_leader(leader_hint: Option<u64>) -> DataProposeResponse {
    DataProposeResponse::refused(&ClusterError::Raft(nodedb_raft::RaftError::NotLeader {
        leader_hint,
        term: 4,
    }))
}

/// Offer to `members` from node 9. Returns the outcome and the nodes asked.
async fn offered(
    members: Vec<u64>,
    answer: impl Fn(u64) -> Result<DataProposeResponse, MemberError>,
) -> (Result<(), OfferError>, Vec<u64>) {
    let asked = Mutex::new(Vec::new());
    let outcome = offer(members, 9, |member| {
        asked.lock().expect("asked").push(member);
        std::future::ready(answer(member))
    })
    .await;
    (outcome, asked.into_inner().expect("asked"))
}

#[tokio::test]
async fn a_leader_that_takes_the_entry_ends_the_offer() {
    let (outcome, asked) = offered(vec![1, 2, 3], |_| Ok(DataProposeResponse::ok(5, 40))).await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(asked, vec![1]);
}

#[tokio::test]
async fn a_redirect_asks_the_named_leader_next() {
    let (outcome, asked) = offered(vec![1, 2, 3], |member| match member {
        3 => Ok(DataProposeResponse::ok(5, 40)),
        _ => Ok(not_leader(Some(3))),
    })
    .await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(asked, vec![1, 3]);
}

#[tokio::test]
async fn a_member_that_is_down_leaves_the_others_to_ask() {
    let (outcome, asked) = offered(vec![1, 2], |member| match member {
        1 => Err(MemberError::TimedOut),
        _ => Ok(DataProposeResponse::ok(5, 40)),
    })
    .await;
    assert!(outcome.is_ok(), "{outcome:?}");
    assert_eq!(asked, vec![1, 2]);
}

/// Two members that name each other, and a hint back to this node, end the
/// offer with an error.
#[tokio::test]
async fn a_redirect_loop_ends() {
    let (outcome, asked) = offered(vec![1, 2, 9], |member| {
        Ok(not_leader(Some(if member == 1 { 2 } else { 9 })))
    })
    .await;
    let refusal = outcome.expect_err("no leader");
    assert!(
        matches!(refusal, OfferError::Refused { member: 2, .. }),
        "{refusal}"
    );
    assert_eq!(asked, vec![1, 2]);
}

/// A group whose members are all down names the last one and its reason.
#[tokio::test]
async fn members_that_are_all_down_end_the_offer() {
    let (outcome, asked) = offered(vec![1, 2], |_| Err(MemberError::TimedOut)).await;
    let source = outcome.expect_err("no answer");
    assert_eq!(asked, vec![1, 2]);
    let error = crate::Error::from(AbandonNotTaken {
        group_id: 7,
        source,
    });
    assert!(matches!(
        error,
        crate::Error::Dispatch { ref detail }
            if detail == "redo stream abandon: no leader of raft group 7 took it: node 2: no answer in time"
    ));
}

/// A node forwards only for a group its routing table places elsewhere.
#[tokio::test]
async fn only_a_group_on_other_nodes_is_forwarded() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let mut shared = SharedState::new(dispatcher, wal).expect("shared state");
    let vshard = VShardId::new(2);
    let mut routing = RoutingTable::uniform(1, &[1, 2, 3], 3);
    let group_id = routing.group_for_vshard(2).expect("group");
    routing.set_leader(group_id, 3);
    {
        let state = std::sync::Arc::get_mut(&mut shared).expect("sole owner");
        state.node_id = 2;
        state.cluster_routing = None;
        assert_eq!(group_hosted_elsewhere(state, vshard), None);
        state.cluster_routing = Some(std::sync::Arc::new(std::sync::RwLock::new(routing)));
    }
    assert_eq!(group_hosted_elsewhere(&shared, vshard), None);
    shared
        .cluster_routing
        .as_ref()
        .expect("routing")
        .write()
        .expect("lock")
        .set_group_members(group_id, vec![1, 3]);
    assert_eq!(group_hosted_elsewhere(&shared, vshard), Some(group_id));
    assert_eq!(members_leader_first(&shared, group_id), vec![3, 1]);
}
