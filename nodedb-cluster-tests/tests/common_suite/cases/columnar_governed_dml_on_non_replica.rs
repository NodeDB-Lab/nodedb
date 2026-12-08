// SPDX-License-Identifier: BUSL-1.1

//! A governed columnar UPDATE/DELETE issued on a node that does not replicate
//! the collection's home group resolves its rows on the group's owner.
//!
//! A columnar write under a write policy resolves to the rows it writes
//! before it is proposed. The resolve pass reads the collection's rows. With
//! a replication factor of 1, one node holds them. A statement sent to any
//! other node must resolve on the owner, apply the policy, and write the
//! owner's rows.

use std::time::Duration;

use crate::common;
use common::cluster_harness::shared_steps::db_detail;
use common::cluster_harness::wait::wait_for;
use common::cluster_harness::{TestCluster, TestClusterNode};
use common::pgwire_harness::raw_pgwire::{RawPgConn, command_tags, error_sqlstate};

const COLLECTION: &str = "col_gov_nonrep";
const WRITER: &str = "col_gov_nonrep_writer";

/// Every `(id, n)` row of the collection that `node` reads, sorted by id.
async fn stored(node: &TestClusterNode) -> Vec<(String, String)> {
    let sql = format!("SELECT id, n FROM {COLLECTION}");
    let messages = node
        .client
        .simple_query(&sql)
        .await
        .unwrap_or_else(|e| panic!("node {} runs {sql}: {}", node.node_id, db_detail(&e)));
    let mut rows: Vec<(String, String)> = messages
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some((
                r.get(0).unwrap_or_default().to_string(),
                r.get(1).unwrap_or_default().to_string(),
            )),
            _ => None,
        })
        .collect();
    rows.sort();
    rows
}

/// Run `sql` as the writer and return its command tags, or panic with the
/// server's error body.
async fn tags(conn: &mut RawPgConn, sql: &str) -> Vec<String> {
    let messages = conn
        .try_simple_query(sql)
        .await
        .unwrap_or_else(|body| panic!("{sql}: {}", String::from_utf8_lossy(&body)));
    command_tags(&messages)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_governed_columnar_write_on_a_node_outside_the_home_group_resolves_on_the_owner() {
    let cluster = TestCluster::spawn_three_with_replication_factor(1)
        .await
        .expect("cluster");
    governed_write_on_a_non_replica(cluster).await;
}

/// The owner runs the resolve pass on every core. Only the core of the
/// collection's vShard holds its rows, and the other cores add none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_governed_columnar_write_on_a_non_replica_resolves_on_a_multi_core_owner() {
    let cluster = TestCluster::spawn_three_with_replication_factor_and_cores(1, 2)
        .await
        .expect("cluster");
    governed_write_on_a_non_replica(cluster).await;
}

/// Seed the collection, add a write policy, and run a governed UPDATE and
/// DELETE as the writer on a node that does not replicate the home group.
async fn governed_write_on_a_non_replica(cluster: TestCluster) {
    for sql in [
        format!(
            "CREATE COLLECTION {COLLECTION} (id BIGINT PRIMARY KEY, owner TEXT, n BIGINT) \
             WITH (engine='columnar')"
        ),
        format!("CREATE USER {WRITER} WITH PASSWORD 'col-gov-nonrep-secret-42'"),
        format!("GRANT ROLE readwrite TO {WRITER}"),
    ] {
        cluster
            .exec_ddl_on_any_leader(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let group_id = cluster.nodes[0]
        .group_id_for_collection(COLLECTION)
        .expect("the collection's data group");
    // Placement convergence removes the nodes outside the group's placement,
    // so exactly one node ends up replicating it.
    wait_for(
        "exactly one node replicates the collection's group",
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

    for (id, owner, n) in [(1, WRITER, 10), (2, "alice", 20), (3, WRITER, 30)] {
        node.client
            .simple_query(&format!(
                "INSERT INTO {COLLECTION} (id, owner, n) VALUES ({id}, '{owner}', {n})"
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {id}: {}", db_detail(&e)));
    }
    let policy = format!(
        "CREATE RLS POLICY col_gov_nonrep_w ON {COLLECTION} FOR WRITE \
         USING (owner = $auth.username)"
    );
    cluster
        .exec_ddl_on_any_leader(&policy)
        .await
        .unwrap_or_else(|e| panic!("{policy}: {e}"));
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;

    let mut conn = RawPgConn::connect(node.pg_addr.port(), WRITER, "default").await;

    let sql = format!("UPDATE {COLLECTION} SET n = 11 WHERE id = 1");
    assert_eq!(tags(&mut conn, &sql).await, ["UPDATE 1"], "{sql}");

    let sql = format!("UPDATE {COLLECTION} SET n = 21 WHERE id = 2");
    let Err(body) = conn.try_simple_query(&sql).await else {
        panic!("{sql}: the write policy must refuse this row");
    };
    assert_eq!(
        error_sqlstate(&body).as_deref(),
        Some("42501"),
        "{sql}: {}",
        String::from_utf8_lossy(&body)
    );

    let sql = format!("DELETE FROM {COLLECTION} WHERE id = 3");
    assert_eq!(tags(&mut conn, &sql).await, ["DELETE 1"], "{sql}");

    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_eq!(
        stored(node).await,
        [
            ("1".to_string(), "11".to_string()),
            ("2".to_string(), "20".to_string()),
        ],
        "the owner holds the governed UPDATE and DELETE"
    );

    cluster.shutdown().await;
}
