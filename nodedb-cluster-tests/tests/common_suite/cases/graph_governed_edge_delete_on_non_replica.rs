// SPDX-License-Identifier: BUSL-1.1

//! A governed `GRAPH DELETE EDGE` issued on a node that does not replicate the
//! edge's home group decides its policy on the owner.
//!
//! An edge lives on the vShard of its source endpoint, and one core of the
//! owner holds it. With a replication factor of 1, one node holds each group.
//! A delete sent to any other node must reach that core. A core without the
//! edge has nothing to judge and answers that the policy refuses it.

use std::time::Duration;

use nodedb_types::id::VShardId;

use crate::common;
use common::cluster_harness::shared_steps::db_detail;
use common::cluster_harness::wait::wait_for;
use common::cluster_harness::{TestCluster, TestClusterNode};
use common::pgwire_harness::raw_pgwire::{RawPgConn, error_sqlstate};

const COLLECTION: &str = "edge_gov_nonrep";
const WRITER: &str = "edge_gov_nonrep_writer";
/// The source of both edges, so one node lacks both.
const SOURCE: &str = "hub";

/// The data group that homes the edges of `SOURCE`.
fn home_group(node: &TestClusterNode) -> u64 {
    node.shared
        .cluster_routing
        .as_ref()
        .expect("cluster routing")
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .group_for_vshard(VShardId::from_key(SOURCE.as_bytes()).as_u32())
        .expect("the edges' data group")
}

/// The targets of the edges of `SOURCE`, sorted.
async fn targets(node: &TestClusterNode) -> Vec<String> {
    let sql = format!("GRAPH NEIGHBORS IN '{COLLECTION}' OF '{SOURCE}' DIRECTION out");
    let messages = node
        .client
        .simple_query(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {}", db_detail(&e)));
    let mut targets: Vec<String> = messages
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0),
            _ => None,
        })
        .flat_map(|row| serde_json::from_str::<Vec<serde_json::Value>>(row).expect("neighbors"))
        .filter_map(|entry| entry.get("node")?.as_str().map(str::to_owned))
        .collect();
    targets.sort();
    targets
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_governed_edge_delete_on_a_non_replica_is_decided_on_the_core_of_the_edge() {
    let cluster = TestCluster::spawn_three_with_replication_factor_and_cores(1, 2)
        .await
        .expect("cluster");
    for sql in [
        format!("CREATE COLLECTION {COLLECTION}"),
        format!("CREATE USER {WRITER} WITH PASSWORD 'edge-gov-nonrep-secret-42'"),
        format!("GRANT ROLE readwrite TO {WRITER}"),
    ] {
        cluster
            .exec_ddl_on_any_leader(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let group_id = home_group(&cluster.nodes[0]);
    wait_for(
        "exactly one node replicates the group of the edges",
        Duration::from_secs(30),
        Duration::from_millis(50),
        || {
            cluster
                .nodes
                .iter()
                .filter(|node| node.replicates_data_group(group_id))
                .count()
                == 1
        },
    )
    .await;
    let node = cluster
        .nodes
        .iter()
        .find(|node| !node.replicates_data_group(group_id))
        .expect("a node that does not replicate the group");

    for (target, owner) in [("mine", WRITER), ("theirs", "alice")] {
        let sql = format!(
            "GRAPH INSERT EDGE IN '{COLLECTION}' FROM '{SOURCE}' TO '{target}' TYPE 'knows' \
             PROPERTIES '{{\"owner\":\"{owner}\"}}'"
        );
        node.client
            .simple_query(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {}", db_detail(&e)));
    }
    let policy = format!(
        "CREATE RLS POLICY edge_gov_nonrep_w ON {COLLECTION} FOR WRITE \
         USING (owner = $auth.username)"
    );
    cluster
        .exec_ddl_on_any_leader(&policy)
        .await
        .unwrap_or_else(|e| panic!("{policy}: {e}"));
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_eq!(targets(node).await, ["mine", "theirs"]);

    let delete = |target: &str| {
        format!("GRAPH DELETE EDGE IN '{COLLECTION}' FROM '{SOURCE}' TO '{target}' TYPE 'knows'")
    };
    let mut conn = RawPgConn::connect(node.pg_addr.port(), WRITER, "default").await;
    if let Err(body) = conn.try_simple_query(&delete("mine")).await {
        panic!("the owner's delete: {}", String::from_utf8_lossy(&body));
    }
    let Err(body) = conn.try_simple_query(&delete("theirs")).await else {
        panic!("the write policy must refuse the other owner's edge");
    };
    assert_eq!(
        error_sqlstate(&body).as_deref(),
        Some("42501"),
        "{}",
        String::from_utf8_lossy(&body)
    );

    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_eq!(targets(node).await, ["theirs"]);

    cluster.shutdown().await;
}
