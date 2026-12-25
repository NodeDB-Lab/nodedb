// SPDX-License-Identifier: BUSL-1.1

//! Restart authorization-lease regression test for `nodedb#689`.
//!
//! 1. Boot a 3-node cluster, create a collection, insert a row, and wait for
//!    all three nodes to hold authorization leases.
//! 2. Stop all three nodes and restart all three together; verify every node
//!    regains its authorization lease and reports non-zero sequencer coverage.
//! 3. Stop one node against the two running peers, restart it, and verify all
//!    three nodes regain authorization leases and serve reads.

use nodedb_cluster::calvin::SEQUENCER_GROUP_ID;

use crate::common::cluster_harness::TestCluster;

fn assert_sequencer_applied_nonzero(cluster: &TestCluster, phase: &str) {
    for node in &cluster.nodes {
        let watcher_applied = node
            .shared
            .applied_index_watcher(SEQUENCER_GROUP_ID)
            .current();
        let raft_applied = node
            .shared
            .raft_group_status(SEQUENCER_GROUP_ID)
            .map_or(0, |s| s.last_applied);
        assert!(
            watcher_applied > 0 || raft_applied > 0,
            "{phase}: node {} reported zero SEQUENCER_GROUP_ID applied index \
             (watcher={watcher_applied}, raft={raft_applied})",
            node.node_id
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn auth_lease_recovers_after_full_and_single_node_restart() {
    let cluster = TestCluster::spawn_three()
        .await
        .expect("spawn 3-node cluster");
    cluster.wait_for_authorization_leases().await;

    cluster.nodes[0]
        .exec("CREATE COLLECTION lease_restart_docs (id INT PRIMARY KEY, body TEXT)")
        .await
        .expect("create collection");
    cluster.nodes[0]
        .exec("INSERT INTO lease_restart_docs (id, body) VALUES (1, 'hello')")
        .await
        .expect("insert row");
    cluster.wait_for_authorization_leases().await;

    // Full 3-node stop and restart.
    let stopped = cluster.stop_all().await.expect("stop all 3 nodes");
    let mut cluster = stopped.start_all().await.expect("restart all 3 nodes");
    cluster.wait_for_authorization_leases().await;
    assert_sequencer_applied_nonzero(&cluster, "after full 3-node restart");

    // Single-node stop and restart against the two running peers.
    let stopped_node3 = cluster.stop_member(2).await.expect("stop node 3");
    cluster
        .restart_member(stopped_node3)
        .await
        .expect("restart node 3 against running peers");
    cluster.wait_for_authorization_leases().await;
    assert_sequencer_applied_nonzero(&cluster, "after single-node restart");

    let rows = cluster.nodes[2]
        .query_named_rows("SELECT id, body FROM lease_restart_docs ORDER BY id")
        .await
        .expect("query restarted node 3");
    assert_eq!(rows.len(), 1, "restarted node 3 should serve existing row");

    cluster.shutdown().await;
}
