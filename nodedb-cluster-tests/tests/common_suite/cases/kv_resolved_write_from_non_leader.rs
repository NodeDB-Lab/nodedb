// SPDX-License-Identifier: BUSL-1.1
//! A KV write that resolves before it is proposed works from any node.
//!
//! A predicate UPDATE/DELETE and an `INSERT ... ON CONFLICT DO NOTHING`
//! depend on stored rows, so the log record names the rows they write. A
//! pgwire autocommit statement sent to a node that does not lead the
//! collection's data group goes through the gateway. The statement must
//! answer as it does on the leader, and every replica must hold the result.

use crate::common;
use common::cluster_harness::{TestCluster, TestClusterNode};

use std::time::{Duration, Instant};

use nodedb::types::DatabaseId;

const PREDICATE: &str = "kv_resolve_fwd_pred";
const CONFLICT: &str = "kv_resolve_fwd_conflict";

fn pg_detail(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => format!("{}: {}", db.code().code(), db.message()),
        None => format!("{e}"),
    }
}

/// The row count `sql` reports in its command tag.
async fn affected(node: &TestClusterNode, sql: &str) -> u64 {
    let messages = node
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("node {} runs {sql}: {}", node.node_id, pg_detail(&e)));
    messages
        .into_iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::CommandComplete(n) => Some(n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("statement reported no command tag: {sql}"))
}

/// Every `(key, n)` row of `collection` that `node` reads, sorted by key.
async fn stored(node: &TestClusterNode, collection: &str) -> Result<Vec<(String, String)>, String> {
    let sql = format!("SELECT key, n FROM {collection}");
    let messages = node
        .client
        .simple_query(&sql)
        .await
        .map_err(|e| pg_detail(&e))?;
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
    Ok(rows)
}

/// The leader node id of the data group that owns `collection`.
fn group_leader(cluster: &TestCluster, collection: &str) -> u64 {
    let vshard = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, collection).vshard();
    let routing = cluster.nodes[0]
        .shared
        .cluster_routing
        .as_ref()
        .expect("cluster_routing")
        .read()
        .unwrap_or_else(|p| p.into_inner());
    let group = routing
        .group_for_vshard(vshard.as_u32())
        .expect("the collection's vShard maps to a data group");
    routing
        .group_info(group)
        .map(|info| info.leader)
        .unwrap_or(0)
}

/// A node that does not lead the data group that owns `collection`.
fn non_leader<'a>(cluster: &'a TestCluster, collection: &str) -> &'a TestClusterNode {
    let leader_id = group_leader(cluster, collection);
    assert_ne!(leader_id, 0, "the data group of {collection} has no leader");
    cluster
        .nodes
        .iter()
        .find(|n| n.node_id != leader_id)
        .expect("a 3-node cluster has a node that does not lead the group")
}

/// Create a KV collection `(key, n)` and seed `rows` through node 0.
async fn seed(cluster: &TestCluster, collection: &str, rows: &[(&str, i64)]) {
    cluster
        .exec_ddl_on_any_leader(&format!(
            "CREATE COLLECTION {collection} (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {collection}: {e}"));
    for (key, n) in rows {
        cluster.nodes[0]
            .client
            .simple_query(&format!(
                "INSERT INTO {collection} (key, n) VALUES ('{key}', {n})"
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {collection}/{key}: {}", pg_detail(&e)));
    }
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
}

/// Wait until every node reads `want` from `collection`.
async fn assert_every_node_reads(
    cluster: &TestCluster,
    collection: &str,
    want: &[(&str, &str)],
    what: &str,
) {
    let want: Vec<(String, String)> = want
        .iter()
        .map(|(k, n)| ((*k).to_string(), (*n).to_string()))
        .collect();
    for node in &cluster.nodes {
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut last = Err(String::from("never read"));
        while Instant::now() < deadline {
            last = stored(node, collection).await;
            if last.as_ref() == Ok(&want) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        assert_eq!(
            last,
            Ok(want.clone()),
            "node {} must read the rows after {what}",
            node.node_id
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_predicate_update_and_delete_from_a_non_leader_write_every_replica() {
    let cluster = TestCluster::spawn_three()
        .await
        .expect("spawn 3-node cluster");
    seed(&cluster, PREDICATE, &[("k1", 10), ("k2", 20), ("k3", 30)]).await;

    let node = non_leader(&cluster, PREDICATE);
    let updated = affected(node, &format!("UPDATE {PREDICATE} SET n = 0 WHERE n > 10")).await;
    assert_eq!(updated, 2, "the predicate UPDATE matches k2 and k3");
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_every_node_reads(
        &cluster,
        PREDICATE,
        &[("k1", "10"), ("k2", "0"), ("k3", "0")],
        "the predicate UPDATE",
    )
    .await;

    let node = non_leader(&cluster, PREDICATE);
    let deleted = affected(node, &format!("DELETE FROM {PREDICATE} WHERE n < 5")).await;
    assert_eq!(deleted, 2, "the predicate DELETE matches k2 and k3");
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_every_node_reads(&cluster, PREDICATE, &[("k1", "10")], "the predicate DELETE").await;

    for node in cluster.nodes {
        node.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_insert_on_conflict_do_nothing_from_a_non_leader_keeps_the_stored_row() {
    let cluster = TestCluster::spawn_three()
        .await
        .expect("spawn 3-node cluster");
    seed(&cluster, CONFLICT, &[("k1", 10)]).await;

    let node = non_leader(&cluster, CONFLICT);
    let inserted = affected(
        node,
        &format!(
            "INSERT INTO {CONFLICT} (key, n) VALUES ('k1', 99), ('k2', 20) ON CONFLICT DO NOTHING"
        ),
    )
    .await;
    assert_eq!(inserted, 1, "only k2 is new");
    cluster
        .wait_for_full_apply_convergence(Duration::from_secs(15))
        .await;
    assert_every_node_reads(
        &cluster,
        CONFLICT,
        &[("k1", "10"), ("k2", "20")],
        "ON CONFLICT DO NOTHING",
    )
    .await;

    for node in cluster.nodes {
        node.shutdown().await;
    }
}
