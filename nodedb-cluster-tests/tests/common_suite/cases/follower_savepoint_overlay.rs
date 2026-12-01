// SPDX-License-Identifier: BUSL-1.1

//! `SAVEPOINT` and `ROLLBACK TO SAVEPOINT` on a follower node must forward to
//! the vShard leader that holds the transaction's staging overlay.

use std::time::Duration;

use nodedb_types::DatabaseId;

use crate::common::cluster_harness::TestCluster;

const CONVERGE: Duration = Duration::from_secs(20);

/// Return the node index of a replica that does not lead `collection`'s vShard.
fn follower_of(cluster: &TestCluster, collection: &str) -> usize {
    let vshard = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, collection)
        .vshard()
        .as_u32();
    let routing = cluster.nodes[0]
        .shared
        .cluster_routing
        .as_ref()
        .expect("cluster routing")
        .read()
        .unwrap_or_else(|p| p.into_inner());
    let group = routing.group_for_vshard(vshard).expect("vShard group");
    let leader = routing.group_info(group).map_or(0, |info| info.leader);
    cluster
        .nodes
        .iter()
        .position(|node| node.node_id != leader)
        .expect("at least one follower node")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn follower_savepoint_rewinds_leader_overlay_and_allows_reinsert() {
    let cluster = TestCluster::spawn_three_with_replication_factor(3)
        .await
        .expect("spawn 3-node cluster");
    cluster
        .exec_ddl_on_any_leader(
            "CREATE COLLECTION fsp_items (id TEXT PRIMARY KEY, val TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    cluster.wait_for_full_apply_convergence(CONVERGE).await;

    let follower = &cluster.nodes[follower_of(&cluster, "fsp_items")];
    follower.exec("BEGIN").await.expect("begin on follower");
    follower
        .exec("INSERT INTO fsp_items (id, val) VALUES ('k1', 'keep')")
        .await
        .expect("insert before savepoint");
    follower
        .exec("SAVEPOINT s1")
        .await
        .expect("savepoint on follower");
    follower
        .exec("INSERT INTO fsp_items (id, val) VALUES ('k2', 'rolled_back')")
        .await
        .expect("insert after savepoint");
    follower
        .exec("ROLLBACK TO SAVEPOINT s1")
        .await
        .expect("rollback to savepoint on follower");

    let in_block = follower
        .query_named_rows("SELECT id FROM fsp_items ORDER BY id")
        .await
        .expect("read inside block after rollback to savepoint");
    assert_eq!(
        in_block.len(),
        1,
        "rolled-back row must disappear from RYOW"
    );
    assert_eq!(in_block[0].get("id").map(String::as_str), Some("k1"));

    // Re-inserting 'k2' in the same transaction must succeed rather than hitting 23505.
    follower
        .exec("INSERT INTO fsp_items (id, val) VALUES ('k2', 'reinserted')")
        .await
        .expect("reinsert after rollback to savepoint");
    follower.exec("COMMIT").await.expect("commit");
    cluster.wait_for_full_apply_convergence(CONVERGE).await;

    let committed = follower
        .query_named_rows("SELECT id, val FROM fsp_items ORDER BY id")
        .await
        .expect("read committed rows");
    assert_eq!(committed.len(), 2);
    assert_eq!(
        committed[1].get("val").map(String::as_str),
        Some("reinserted")
    );
}
