// SPDX-License-Identifier: BUSL-1.1

//! Deterministic packet loss and artificial inter-node latency resilience test.
//!
//! Injects `drop_every(4)` and `delay(15ms)` across all 3 nodes during
//! cross-shard Calvin transactions and single-shard Document/KV writes. Every
//! write either commits atomically across shards or returns a clean error;
//! once faults clear, all 3 nodes converge and return identical data.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::super::vshard_names::distinct_vshard_collections;
use super::helpers::{
    CONVERGE, ChaosWriteOutcome, assert_all_replicas_converged, assert_contains_all,
    assert_uncertain_atomic, connect_strict, exec_retrying_transient, query_pairs, run_chaos_write,
    wait_collections_ready, wait_sequencer_ready,
};
use crate::common::cluster_harness::TestCluster;

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn packet_loss_and_latency_during_calvin_transactions() {
    let (doc_col, kv_col) = distinct_vshard_collections("chaos_loss_doc", "chaos_loss_kv");
    let cluster = TestCluster::spawn_three().await.expect("3-node cluster");

    for ddl in [
        format!("CREATE COLLECTION {doc_col} (id TEXT PRIMARY KEY, val TEXT)"),
        format!("CREATE COLLECTION {kv_col} (id TEXT PRIMARY KEY, val INT) WITH (engine='kv')"),
    ] {
        cluster
            .exec_ddl_on_any_leader(&ddl)
            .await
            .unwrap_or_else(|e| panic!("{ddl}: {e}"));
    }
    wait_collections_ready(&cluster, &[&doc_col, &kv_col], 2).await;
    wait_sequencer_ready(&cluster).await;

    let mut committed_docs = BTreeMap::new();
    let mut committed_kv = BTreeMap::new();
    exec_retrying_transient(
        &cluster.nodes[0].client,
        "seed doc",
        &format!("INSERT INTO {doc_col} (id, val) VALUES ('seed_doc', 'init')"),
        CONVERGE,
    )
    .await;
    committed_docs.insert("seed_doc".to_owned(), "init".to_owned());
    exec_retrying_transient(
        &cluster.nodes[0].client,
        "seed kv",
        &format!("INSERT INTO {kv_col} (id, val) VALUES ('seed_kv', 1)"),
        CONVERGE,
    )
    .await;
    committed_kv.insert("seed_kv".to_owned(), "1".to_owned());
    cluster.wait_for_full_apply_convergence(CONVERGE).await;

    let mut sessions = Vec::with_capacity(cluster.nodes.len());
    for node in &cluster.nodes {
        let client = connect_strict(node).await;
        client
            .simple_query("SET statement_timeout = '5s'")
            .await
            .expect("SET statement_timeout");
        sessions.push(client);
    }

    // Deterministic fault injection: drop every 4th outbound attempt and add
    // 15ms inter-node latency across every node in the cluster.
    cluster.set_drop_every(4);
    cluster.set_delay(Duration::from_millis(15));

    let mut uncertain_calvin = BTreeSet::new();
    let mut aborted_calvin = BTreeSet::new();
    let mut calvin_commit_count = 0usize;

    for i in 0..12 {
        let id = format!("cal_{i}");
        let doc_val = format!("dv_{i}");
        let kv_val = 100 + i;
        let sql = format!(
            "BEGIN; \
             INSERT INTO {doc_col} (id, val) VALUES ('{id}', '{doc_val}'); \
             INSERT INTO {kv_col} (id, val) VALUES ('{id}', {kv_val}); \
             COMMIT"
        );
        let client = &sessions[i % sessions.len()];
        match run_chaos_write(client, &format!("calvin txn {id}"), &sql).await {
            ChaosWriteOutcome::Committed => {
                calvin_commit_count += 1;
                committed_docs.insert(id.clone(), doc_val);
                committed_kv.insert(id, kv_val.to_string());
            }
            ChaosWriteOutcome::Uncertain => {
                uncertain_calvin.insert(id);
            }
            ChaosWriteOutcome::CleanError => {
                aborted_calvin.insert(id);
            }
        }
    }

    let mut aborted_single_doc = BTreeSet::new();
    let mut aborted_single_kv = BTreeSet::new();
    for i in 0..9 {
        let client = &sessions[i % sessions.len()];
        let doc_id = format!("sd_{i}");
        let doc_val = format!("sv_{i}");
        match run_chaos_write(
            client,
            &format!("single doc {doc_id}"),
            &format!("INSERT INTO {doc_col} (id, val) VALUES ('{doc_id}', '{doc_val}')"),
        )
        .await
        {
            ChaosWriteOutcome::Committed => {
                committed_docs.insert(doc_id, doc_val);
            }
            ChaosWriteOutcome::Uncertain => {}
            ChaosWriteOutcome::CleanError => {
                aborted_single_doc.insert(doc_id);
            }
        }

        let kv_id = format!("sk_{i}");
        let kv_val = 500 + i;
        match run_chaos_write(
            client,
            &format!("single kv {kv_id}"),
            &format!("INSERT INTO {kv_col} (id, val) VALUES ('{kv_id}', {kv_val})"),
        )
        .await
        {
            ChaosWriteOutcome::Committed => {
                committed_kv.insert(kv_id, kv_val.to_string());
            }
            ChaosWriteOutcome::Uncertain => {}
            ChaosWriteOutcome::CleanError => {
                aborted_single_kv.insert(kv_id);
            }
        }
    }

    assert!(
        calvin_commit_count > 0,
        "at least one cross-shard Calvin transaction must commit under drop_every(4) + 15ms delay"
    );

    cluster.clear_faults();
    cluster.wait_for_full_apply_convergence(CONVERGE).await;
    cluster.wait_for_authorization_leases().await;
    assert_all_replicas_converged(&cluster, &[&doc_col], &[&kv_col]).await;

    let doc_sql = format!("SELECT id, val FROM {doc_col} ORDER BY id");
    let kv_sql = format!("SELECT id, val FROM {kv_col} ORDER BY id");
    for node in &cluster.nodes {
        let doc_rows = query_pairs(&node.client, &doc_sql).await;
        let kv_rows = query_pairs(&node.client, &kv_sql).await;

        assert_contains_all(
            &doc_rows,
            &committed_docs,
            &format!("node {} docs", node.node_id),
        );
        assert_contains_all(
            &kv_rows,
            &committed_kv,
            &format!("node {} kv", node.node_id),
        );
        assert_uncertain_atomic(
            &doc_rows,
            &kv_rows,
            &uncertain_calvin,
            &format!("node {} uncertain calvin", node.node_id),
        );

        let doc_ids: BTreeSet<&str> = doc_rows.iter().map(|(id, _)| id.as_str()).collect();
        let kv_ids: BTreeSet<&str> = kv_rows.iter().map(|(id, _)| id.as_str()).collect();
        for id in &aborted_calvin {
            assert!(
                !doc_ids.contains(id.as_str()) && !kv_ids.contains(id.as_str()),
                "node {}: clean-aborted Calvin key {id} leaked",
                node.node_id
            );
        }
        for id in &aborted_single_doc {
            assert!(
                !doc_ids.contains(id.as_str()),
                "node {}: clean-aborted doc key {id} leaked",
                node.node_id
            );
        }
        for id in &aborted_single_kv {
            assert!(
                !kv_ids.contains(id.as_str()),
                "node {}: clean-aborted kv key {id} leaked",
                node.node_id
            );
        }
    }

    cluster.shutdown().await;
}
