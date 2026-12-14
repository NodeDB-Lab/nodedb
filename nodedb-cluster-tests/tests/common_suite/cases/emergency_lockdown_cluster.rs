// SPDX-License-Identifier: BUSL-1.1
//! A `PERSIST` lockdown and a ban reach every node, including a node that
//! was down when they were set.
//!
//! `EMERGENCY LOCKDOWN` and `BLACKLIST IP` propose metadata entries. Each
//! node applies them to its own enforcement state, so a request to any node
//! meets the same lockdown and the same ban. A node that rejoins replays the
//! entries or installs a metadata snapshot, and enforces both before it
//! serves a client.

use crate::common;

use std::time::Duration;

use common::cluster_harness::{TestCluster, TestClusterNode, wait_for};

const DEADLINE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(50);
const BANNED_BLOCK: &str = "10.77.0.0/16";
const BANNED_ADDRESS: &str = "10.77.1.1";

fn banned(node: &TestClusterNode) -> bool {
    node.shared.blacklist.check_ip(BANNED_ADDRESS).is_some()
}

fn locked(node: &TestClusterNode) -> bool {
    node.shared.emergency.is_locked_down()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_lockdown_and_a_ban_reach_every_node_and_lift_everywhere() {
    let cluster = TestCluster::spawn_three().await.expect("3-node cluster");
    cluster
        .exec_ddl_on_any_leader(&format!(
            "BLACKLIST IP '{BANNED_BLOCK}' REASON 'drill'"
        ))
        .await
        .expect("ban a block on the leader");
    cluster
        .exec_ddl_on_any_leader("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock the cluster on the leader");

    for node in &cluster.nodes {
        wait_for(
            "the node enforces the ban",
            DEADLINE,
            POLL,
            || banned(node),
        )
        .await;
        wait_for(
            "the node enforces the lockdown",
            DEADLINE,
            POLL,
            || locked(node),
        )
        .await;
    }

    cluster
        .exec_ddl_on_any_leader("EMERGENCY UNLOCK")
        .await
        .expect("unlock on the leader");
    cluster
        .exec_ddl_on_any_leader(&format!("UNBLACKLIST IP '{BANNED_BLOCK}'"))
        .await
        .expect("lift the ban on the leader");
    for node in &cluster.nodes {
        wait_for(
            "the node lifts the lockdown",
            DEADLINE,
            POLL,
            || !locked(node),
        )
        .await;
        wait_for("the node lifts the ban", DEADLINE, POLL, || !banned(node)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_node_that_was_down_enforces_the_lockdown_and_the_ban_after_it_rejoins() {
    let mut cluster = TestCluster::spawn_three().await.expect("3-node cluster");
    let leader_id = cluster.nodes[0].metadata_group_leader();
    let lagging_index = cluster
        .nodes
        .iter()
        .position(|node| node.node_id != leader_id)
        .expect("a node that does not lead the metadata group");
    let lagging_id = cluster.nodes[lagging_index].node_id;

    let stopped = cluster
        .stop_member(lagging_index)
        .await
        .expect("stop a replica");
    cluster
        .exec_ddl_on_any_leader(&format!(
            "BLACKLIST IP '{BANNED_BLOCK}' REASON 'drill'"
        ))
        .await
        .expect("ban a block while the replica is down");
    cluster
        .exec_ddl_on_any_leader("EMERGENCY LOCKDOWN REASON 'drill' PERSIST")
        .await
        .expect("lock the cluster while the replica is down");

    cluster
        .restart_member(stopped)
        .await
        .expect("restart the replica");
    let rejoined = cluster
        .nodes
        .iter()
        .find(|node| node.node_id == lagging_id)
        .expect("the replica is back");
    wait_for(
        "the rejoined node enforces the ban",
        DEADLINE,
        POLL,
        || banned(rejoined),
    )
    .await;
    wait_for(
        "the rejoined node enforces the lockdown",
        DEADLINE,
        POLL,
        || locked(rejoined),
    )
    .await;
}
