// SPDX-License-Identifier: BUSL-1.1

//! Shared setup, retry, query, and replica-convergence helpers for the cluster
//! chaos suite.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use nodedb::engine::kv::hash_table::KvSnapshotTable;
use nodedb::types::TenantId;
use nodedb_types::error::sqlstate;
use tokio_postgres::SimpleQueryMessage;

use crate::common::cluster_harness::shared_steps::{
    db_detail, group_of, key_collection, leader_of,
};
use crate::common::cluster_harness::snapshot_rows::current_document_rows;
use crate::common::cluster_harness::{
    TestCluster, TestClusterNode, is_no_serving_leader, wait_for, wait_for_async,
};

pub(super) const CONVERGE: Duration = Duration::from_secs(30);
pub(super) const POLL: Duration = Duration::from_millis(100);
const TENANT: TenantId = TenantId::new(1);

/// Open a pgwire session with `cross_shard_txn = 'strict'`.
pub(super) async fn connect_strict(node: &TestClusterNode) -> tokio_postgres::Client {
    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=nodedb dbname=default",
            node.pg_addr.port()
        ),
        tokio_postgres::NoTls,
    )
    .await
    .unwrap_or_else(|e| panic!("connect pgwire on node {}: {e}", node.node_id));
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .simple_query("SET cross_shard_txn = 'strict'")
        .await
        .expect("SET cross_shard_txn = strict");
    client
}

/// Wait until every node in `cluster` observes the same non-zero sequencer leader.
pub(super) async fn wait_sequencer_ready(cluster: &TestCluster) {
    wait_for(
        "sequencer-group leader elected and visible on every node",
        CONVERGE,
        Duration::from_millis(50),
        || {
            let leader = cluster.nodes[0].sequencer_leader();
            leader != 0 && cluster.nodes.iter().all(|n| n.sequencer_leader() == leader)
        },
    )
    .await;
}

/// Wait until every collection in `collections` is visible in every node's
/// catalog and its data group is mounted on at least one node.
pub(super) async fn wait_collections_ready(
    cluster: &TestCluster,
    collections: &[&str],
    expected_min_count: usize,
) {
    wait_for(
        "all nodes see every collection",
        CONVERGE,
        Duration::from_millis(50),
        || {
            cluster
                .nodes
                .iter()
                .all(|n| n.cached_collection_count() >= expected_min_count)
        },
    )
    .await;
    for &coll in collections {
        wait_for(
            &format!("{coll} data group mounted"),
            CONVERGE,
            Duration::from_millis(50),
            || {
                cluster
                    .nodes
                    .iter()
                    .all(|n| n.group_id_for_collection(coll).is_some())
                    && cluster.nodes.iter().any(|n| {
                        n.group_id_for_collection(coll)
                            .is_some_and(|gid| n.hosts_data_group(gid))
                    })
            },
        )
        .await;
    }
}

/// SQLSTATE code string of a pgwire driver error, if the server emitted one.
pub(super) fn pg_sqlstate(err: &tokio_postgres::Error) -> Option<String> {
    err.as_db_error().map(|db| db.code().code().to_owned())
}

/// Classification of a failed write during fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChaosWriteOutcome {
    Committed,
    /// `57014` (`QUERY_CANCELED` / `Unanswered`): outcome is unknown; the write
    /// may have committed on the cluster or rolled back.
    Uncertain,
    /// Clean transient/transport/conflict refusal where the write did not commit.
    CleanError,
}

/// Whether `err` (with extracted SQLSTATE `code`) is an expected transient
/// refusal during fault injection or failover.
fn is_clean_transient(err: &tokio_postgres::Error, code: Option<&str>) -> bool {
    is_no_serving_leader(err)
        || matches!(
            code,
            Some(sqlstate::SERIALIZATION_FAILURE)
                | Some(sqlstate::STALE_READ_NOT_LEADER)
                | Some(sqlstate::OBJECT_NOT_IN_PREREQUISITE_STATE)
                | Some(sqlstate::CANNOT_CONNECT_NOW)
                | Some(sqlstate::DATABASE_DROPPED)
                | Some(sqlstate::INTERNAL_ERROR)
        )
}

/// Execute `sql`, returning [`ChaosWriteOutcome`] or panicking on unexpected
/// non-transient errors (syntax, missing table, constraint violations, etc.).
pub(super) async fn run_chaos_write(
    client: &tokio_postgres::Client,
    what: &str,
    sql: &str,
) -> ChaosWriteOutcome {
    match client.simple_query(sql).await {
        Ok(_) => ChaosWriteOutcome::Committed,
        Err(err) => {
            let _ = client.simple_query("ROLLBACK").await;
            let code = pg_sqlstate(&err);
            if code.as_deref() == Some(sqlstate::QUERY_CANCELED.0) {
                return ChaosWriteOutcome::Uncertain;
            }
            assert!(
                is_clean_transient(&err, code.as_deref()),
                "{what} failed with unexpected non-transient error: {}",
                db_detail(&err)
            );
            ChaosWriteOutcome::CleanError
        }
    }
}

/// Execute `sql` repeatedly across transient leader/lease/conflict refusals
/// until it commits or `deadline` expires.
pub(super) async fn exec_retrying_transient(
    client: &tokio_postgres::Client,
    what: &str,
    sql: &str,
    deadline: Duration,
) {
    let end = Instant::now() + deadline;
    let mut saw_uncertain = false;
    loop {
        match client.simple_query(sql).await {
            Ok(_) => return,
            Err(err) => {
                let _ = client.simple_query("ROLLBACK").await;
                let code = pg_sqlstate(&err);
                if saw_uncertain && code.as_deref() == Some(sqlstate::UNIQUE_VIOLATION) {
                    return;
                }
                if code.as_deref() == Some(sqlstate::QUERY_CANCELED.0) {
                    saw_uncertain = true;
                } else {
                    assert!(
                        is_clean_transient(&err, code.as_deref()),
                        "{what} failed with unexpected error: {}",
                        db_detail(&err)
                    );
                }
            }
        }
        assert!(
            Instant::now() < end,
            "{what} did not commit within {deadline:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Query two text/int columns `(col0, col1)` sorted by `col0`, retrying
/// transient stale-leader / lease refusals.
pub(super) async fn query_pairs(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Vec<(String, String)> {
    let end = Instant::now() + CONVERGE;
    loop {
        match client.simple_query(sql).await {
            Ok(msgs) => {
                let mut rows: Vec<(String, String)> = msgs
                    .into_iter()
                    .filter_map(|m| match m {
                        SimpleQueryMessage::Row(row) => Some((
                            row.get(0).unwrap_or("").to_owned(),
                            row.get(1).unwrap_or("").to_owned(),
                        )),
                        _ => None,
                    })
                    .collect();
                rows.sort();
                return rows;
            }
            Err(err) => {
                let code = pg_sqlstate(&err);
                let retryable = is_no_serving_leader(&err)
                    || matches!(
                        code.as_deref(),
                        Some(sqlstate::STALE_READ_NOT_LEADER) | Some(sqlstate::DATABASE_DROPPED)
                    );
                assert!(
                    retryable && Instant::now() < end,
                    "query `{sql}` failed: {}",
                    db_detail(&err)
                );
                tokio::time::sleep(POLL).await;
            }
        }
    }
}

/// Wait until a subset of surviving nodes (e.g. a majority quorum during a
/// partition) has applied every entry committed across those surviving nodes.
pub(super) async fn wait_quorum_applied(nodes: &[&TestClusterNode], timeout: Duration) {
    wait_for(
        "surviving quorum applied all committed entries",
        timeout,
        Duration::from_millis(25),
        || {
            let mut max_commit: BTreeMap<u64, u64> = BTreeMap::new();
            let mut entries = Vec::new();
            for node in nodes {
                let Some(status_fn) = node.shared.raft_status_fn.get() else {
                    return false;
                };
                for status in status_fn() {
                    let top = max_commit.entry(status.group_id).or_insert(0);
                    *top = (*top).max(status.commit_index);
                    let applied = node.shared.applied_index_watcher(status.group_id).current();
                    entries.push((status.group_id, applied));
                }
            }
            !entries.is_empty()
                && entries.iter().all(|(gid, applied)| {
                    max_commit
                        .get(gid)
                        .is_some_and(|target| *applied >= *target)
                })
        },
    )
    .await;
}

/// Wait until every node in `nodes` reports a non-zero leader not equal to
/// `excluded_leader` for every group it hosts.
pub(super) async fn wait_new_leaders_on_survivors(
    nodes: &[&TestClusterNode],
    excluded_leader: u64,
    timeout: Duration,
) {
    wait_for(
        "surviving quorum elected new leaders for every hosted group",
        timeout,
        POLL,
        || {
            nodes.iter().all(|node| {
                let statuses = node.all_group_leaders();
                !statuses.is_empty()
                    && statuses
                        .into_iter()
                        .all(|(_, leader)| leader != 0 && leader != excluded_leader)
            })
        },
    )
    .await;
}

/// Wait until `collection`'s group on `nodes` has a leader != `excluded_leader`.
pub(super) async fn wait_collection_leader_among(
    nodes: &[&TestClusterNode],
    collection: &str,
    excluded_leader: u64,
    timeout: Duration,
) -> u64 {
    let group_id = group_of(nodes[0], collection);
    let mut elected = 0;
    wait_for(
        &format!("{collection} group {group_id} elects survivor leader"),
        timeout,
        POLL,
        || {
            let leaders: Vec<u64> = nodes.iter().map(|n| leader_of(n, group_id)).collect();
            let first = leaders[0];
            if first != 0 && first != excluded_leader && leaders.iter().all(|&l| l == first) {
                elected = first;
                true
            } else {
                false
            }
        },
    )
    .await;
    elected
}

/// Collect a node's local document + KV rows directly from Data-Plane snapshots
/// (bypassing gateway forwarding).
pub(super) async fn local_doc_and_kv_state(
    node: &TestClusterNode,
    doc_cols: &[&str],
    kv_cols: &[&str],
) -> (
    BTreeMap<String, Vec<u8>>,
    BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>>,
) {
    let mut docs = BTreeMap::new();
    let mut kvs: BTreeMap<String, BTreeMap<Vec<u8>, Vec<u8>>> = kv_cols
        .iter()
        .map(|c| ((*c).to_owned(), BTreeMap::new()))
        .collect();

    for core in 0..node.num_cores() {
        let snap = node.tenant_snapshot_on_core(core, TENANT).await;
        for (row_key, body) in current_document_rows(&snap) {
            if let Some(coll) = key_collection(&row_key)
                && doc_cols.contains(&coll)
            {
                docs.insert(row_key, body);
            }
        }
        for (table_key, bytes) in &snap.kv_tables {
            let bare_name = table_key
                .splitn(3, ':')
                .nth(2)
                .map(|s| s.rsplit('/').next().unwrap_or(s));
            let Some(coll) = bare_name else {
                continue;
            };
            if !kv_cols.contains(&coll) {
                continue;
            }
            let decoded: KvSnapshotTable = zerompk::from_msgpack(bytes)
                .unwrap_or_else(|e| panic!("decode KV snapshot {table_key}: {e}"));
            let map = kvs.entry(coll.to_owned()).or_default();
            for row in decoded.rows {
                map.insert(row.key, row.value);
            }
        }
    }
    (docs, kvs)
}

/// Verify that every node in `cluster` holds identical local document and KV
/// replica snapshots and answers identically on SQL queries.
pub(super) async fn assert_all_replicas_converged(
    cluster: &TestCluster,
    doc_cols: &[&str],
    kv_cols: &[&str],
) {
    wait_for_async(
        "all 3 nodes hold identical local document and KV replica snapshots",
        CONVERGE,
        Duration::from_millis(150),
        || async {
            let mut per_node = Vec::with_capacity(cluster.nodes.len());
            for node in &cluster.nodes {
                per_node.push(local_doc_and_kv_state(node, doc_cols, kv_cols).await);
            }
            per_node.windows(2).all(|pair| pair[0] == pair[1])
        },
    )
    .await;

    for &coll in doc_cols.iter().chain(kv_cols.iter()) {
        let sql = format!("SELECT id, val FROM {coll} ORDER BY id");
        let first = query_pairs(&cluster.nodes[0].client, &sql).await;
        for node in &cluster.nodes[1..] {
            let got = query_pairs(&node.client, &sql).await;
            assert_eq!(
                got, first,
                "node {} diverged on SQL read of {coll}",
                node.node_id
            );
        }
    }
}

/// Assert `expected_ids` (pairs `(id, val)`) are all present in `actual`.
pub(super) fn assert_contains_all(
    actual: &[(String, String)],
    expected: &BTreeMap<String, String>,
    context: &str,
) {
    let map: BTreeMap<&str, &str> = actual
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    for (k, v) in expected {
        assert_eq!(
            map.get(k.as_str()).copied(),
            Some(v.as_str()),
            "{context}: missing or mismatched committed key '{k}'"
        );
    }
}

/// Assert atomicity of uncertain keys across two collections on every node.
pub(super) fn assert_uncertain_atomic(
    doc_rows: &[(String, String)],
    kv_rows: &[(String, String)],
    uncertain: &BTreeSet<String>,
    context: &str,
) {
    let doc_ids: BTreeSet<&str> = doc_rows.iter().map(|(id, _)| id.as_str()).collect();
    let kv_ids: BTreeSet<&str> = kv_rows.iter().map(|(id, _)| id.as_str()).collect();
    for id in uncertain {
        let in_doc = doc_ids.contains(id.as_str());
        let in_kv = kv_ids.contains(id.as_str());
        assert_eq!(
            in_doc, in_kv,
            "{context}: key '{id}' half-committed across doc ({in_doc}) and kv ({in_kv})"
        );
    }
}
