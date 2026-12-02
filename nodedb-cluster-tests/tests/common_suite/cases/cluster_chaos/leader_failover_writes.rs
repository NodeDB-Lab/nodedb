// SPDX-License-Identifier: BUSL-1.1

//! Concurrent Document, KV, and cross-shard Calvin writers across a 3-node
//! cluster while the data-group leader is severed and a surviving node takes
//! over, followed by full convergence when the severed node rejoins.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use super::super::vshard_names::distinct_vshard_collections;
use super::helpers::{
    CONVERGE, ChaosWriteOutcome, assert_all_replicas_converged, assert_contains_all,
    assert_uncertain_atomic, connect_strict, query_pairs, run_chaos_write,
    wait_collection_leader_among, wait_collections_ready, wait_new_leaders_on_survivors,
    wait_quorum_applied, wait_sequencer_ready,
};
use crate::common::cluster_harness::TestCluster;
use crate::common::cluster_harness::shared_steps::leader_index_of;

const PRE_SEVER_ACKS: usize = 4;
const POST_FAILOVER_ACKS: usize = 4;
const MAX_ROUNDS: usize = 80;

#[derive(Default)]
struct WriterRecord {
    docs: BTreeMap<String, String>,
    kvs: BTreeMap<String, String>,
    uncertain_calvin: BTreeSet<String>,
    post_failover_acks: usize,
}

#[allow(clippy::too_many_arguments)]
async fn run_doc_kv_writer(
    writer_id: usize,
    client: tokio_postgres::Client,
    doc_col: String,
    kv_col: String,
    pre_ready: &AtomicUsize,
    severed: &AtomicBool,
    failover_done: &AtomicBool,
) -> WriterRecord {
    let mut rec = WriterRecord::default();
    let mut pre_signaled = false;
    let mut pre_acks = 0usize;

    for round in 0..MAX_ROUNDS {
        let post = failover_done.load(Ordering::Acquire);
        if post && rec.post_failover_acks >= POST_FAILOVER_ACKS {
            break;
        }
        let d_id = format!("w{writer_id}_d_{round}");
        let d_val = format!("vd_{writer_id}_{round}");
        let d_out = run_chaos_write(
            &client,
            &format!("writer {writer_id} doc {d_id}"),
            &format!("INSERT INTO {doc_col} (id, val) VALUES ('{d_id}', '{d_val}')"),
        )
        .await;
        if d_out == ChaosWriteOutcome::Committed {
            rec.docs.insert(d_id, d_val);
        }

        let k_id = format!("w{writer_id}_k_{round}");
        let k_val = writer_id * 1000 + round;
        let k_out = run_chaos_write(
            &client,
            &format!("writer {writer_id} kv {k_id}"),
            &format!("INSERT INTO {kv_col} (id, val) VALUES ('{k_id}', {k_val})"),
        )
        .await;
        if k_out == ChaosWriteOutcome::Committed {
            rec.kvs.insert(k_id, k_val.to_string());
        }

        if d_out == ChaosWriteOutcome::Committed && k_out == ChaosWriteOutcome::Committed {
            pre_acks += 1;
            if post {
                rec.post_failover_acks += 1;
            }
        } else {
            tokio::time::sleep(Duration::from_millis(75)).await;
        }

        if !pre_signaled && pre_acks >= PRE_SEVER_ACKS {
            pre_signaled = true;
            pre_ready.fetch_add(1, Ordering::Release);
        }
        if pre_signaled && !severed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    rec
}

#[allow(clippy::too_many_arguments)]
async fn run_calvin_writer(
    client: tokio_postgres::Client,
    doc_col: String,
    kv_col: String,
    pre_ready: &AtomicUsize,
    severed: &AtomicBool,
    failover_done: &AtomicBool,
) -> WriterRecord {
    let mut rec = WriterRecord::default();
    let mut pre_signaled = false;
    let mut pre_acks = 0usize;

    for round in 0..MAX_ROUNDS {
        let post = failover_done.load(Ordering::Acquire);
        if post && rec.post_failover_acks >= POST_FAILOVER_ACKS {
            break;
        }
        let id = format!("wc_{round}");
        let doc_val = format!("vc_{round}");
        let kv_val = 5000 + round;
        let sql = format!(
            "BEGIN; \
             INSERT INTO {doc_col} (id, val) VALUES ('{id}', '{doc_val}'); \
             INSERT INTO {kv_col} (id, val) VALUES ('{id}', {kv_val}); \
             COMMIT"
        );
        match run_chaos_write(&client, &format!("calvin writer {id}"), &sql).await {
            ChaosWriteOutcome::Committed => {
                rec.docs.insert(id.clone(), doc_val);
                rec.kvs.insert(id, kv_val.to_string());
                pre_acks += 1;
                if post {
                    rec.post_failover_acks += 1;
                }
            }
            ChaosWriteOutcome::Uncertain => {
                rec.uncertain_calvin.insert(id);
                tokio::time::sleep(Duration::from_millis(75)).await;
            }
            ChaosWriteOutcome::CleanError => {
                tokio::time::sleep(Duration::from_millis(75)).await;
            }
        }

        if !pre_signaled && pre_acks >= PRE_SEVER_ACKS {
            pre_signaled = true;
            pre_ready.fetch_add(1, Ordering::Release);
        }
        if pre_signaled && !severed.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    rec
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_writes_under_leader_sever_and_rejoin() {
    let (doc_col, kv_col) = distinct_vshard_collections("chaos_fo_doc", "chaos_fo_kv");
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

    let leader_idx = leader_index_of(&cluster, &doc_col);
    let s1_idx = (leader_idx + 1) % 3;
    let s2_idx = (leader_idx + 2) % 3;
    let leader_id = cluster.nodes[leader_idx].node_id;
    let s1_id = cluster.nodes[s1_idx].node_id;
    let s2_id = cluster.nodes[s2_idx].node_id;

    let w0_client = connect_strict(&cluster.nodes[s1_idx]).await;
    let w1_client = connect_strict(&cluster.nodes[s2_idx]).await;
    let w2_client = connect_strict(&cluster.nodes[s1_idx]).await;
    for client in [&w0_client, &w1_client, &w2_client] {
        client
            .simple_query("SET statement_timeout = '10s'")
            .await
            .expect("SET statement_timeout");
    }

    let isolated_client = connect_strict(&cluster.nodes[leader_idx]).await;
    isolated_client
        .simple_query("SET statement_timeout = '1500ms'")
        .await
        .expect("SET isolated statement_timeout");

    let pre_ready = AtomicUsize::new(0);
    let severed = AtomicBool::new(false);
    let failover_done = AtomicBool::new(false);

    let controller = async {
        while pre_ready.load(Ordering::Acquire) < 3 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        cluster.sever_bidirectional(leader_id, s1_id);
        cluster.sever_bidirectional(leader_id, s2_id);
        severed.store(true, Ordering::Release);

        let new_leader = wait_collection_leader_among(
            &[&cluster.nodes[s1_idx], &cluster.nodes[s2_idx]],
            &doc_col,
            leader_id,
            CONVERGE,
        )
        .await;
        assert_ne!(new_leader, leader_id);
        wait_new_leaders_on_survivors(
            &[&cluster.nodes[s1_idx], &cluster.nodes[s2_idx]],
            leader_id,
            CONVERGE,
        )
        .await;
        failover_done.store(true, Ordering::Release);
    };

    let (r0, r1, r2, ()) = tokio::join!(
        run_doc_kv_writer(
            0,
            w0_client,
            doc_col.clone(),
            kv_col.clone(),
            &pre_ready,
            &severed,
            &failover_done
        ),
        run_doc_kv_writer(
            1,
            w1_client,
            doc_col.clone(),
            kv_col.clone(),
            &pre_ready,
            &severed,
            &failover_done
        ),
        run_calvin_writer(
            w2_client,
            doc_col.clone(),
            kv_col.clone(),
            &pre_ready,
            &severed,
            &failover_done
        ),
        controller,
    );

    assert!(r0.post_failover_acks >= POST_FAILOVER_ACKS);
    assert!(r1.post_failover_acks >= POST_FAILOVER_ACKS);
    assert!(r2.post_failover_acks >= POST_FAILOVER_ACKS);

    // An isolated write sent directly to the severed former leader must not
    // acknowledge.
    let isolated_res = isolated_client
        .simple_query(&format!(
            "INSERT INTO {doc_col} (id, val) VALUES ('isolated_only', 'no_quorum')"
        ))
        .await;
    assert!(
        isolated_res.is_err(),
        "severed former leader must not commit without quorum"
    );

    let mut acked_docs = BTreeMap::new();
    let mut acked_kvs = BTreeMap::new();
    let mut uncertain_calvin = BTreeSet::new();
    for rec in [r0, r1, r2] {
        acked_docs.extend(rec.docs);
        acked_kvs.extend(rec.kvs);
        uncertain_calvin.extend(rec.uncertain_calvin);
    }

    // Verify surviving quorum BEFORE healing the severed node.
    wait_quorum_applied(&[&cluster.nodes[s1_idx], &cluster.nodes[s2_idx]], CONVERGE).await;
    let doc_sql = format!("SELECT id, val FROM {doc_col} ORDER BY id");
    let kv_sql = format!("SELECT id, val FROM {kv_col} ORDER BY id");
    for idx in [s1_idx, s2_idx] {
        let doc_rows = query_pairs(&cluster.nodes[idx].client, &doc_sql).await;
        let kv_rows = query_pairs(&cluster.nodes[idx].client, &kv_sql).await;
        assert_contains_all(
            &doc_rows,
            &acked_docs,
            &format!("surviving quorum node {} docs", cluster.nodes[idx].node_id),
        );
        assert_contains_all(
            &kv_rows,
            &acked_kvs,
            &format!("surviving quorum node {} kv", cluster.nodes[idx].node_id),
        );
        assert_uncertain_atomic(
            &doc_rows,
            &kv_rows,
            &uncertain_calvin,
            &format!(
                "surviving quorum node {} calvin",
                cluster.nodes[idx].node_id
            ),
        );
    }

    // Rejoin the severed former leader and verify full 3-node convergence.
    cluster.clear_faults();
    cluster.wait_for_full_apply_convergence(CONVERGE).await;
    cluster.wait_for_authorization_leases().await;
    assert_all_replicas_converged(&cluster, &[&doc_col], &[&kv_col]).await;

    for node in &cluster.nodes {
        let doc_rows = query_pairs(&node.client, &doc_sql).await;
        let kv_rows = query_pairs(&node.client, &kv_sql).await;
        assert_contains_all(
            &doc_rows,
            &acked_docs,
            &format!("rejoined node {} docs", node.node_id),
        );
        assert_contains_all(
            &kv_rows,
            &acked_kvs,
            &format!("rejoined node {} kv", node.node_id),
        );
        assert_uncertain_atomic(
            &doc_rows,
            &kv_rows,
            &uncertain_calvin,
            &format!("rejoined node {} calvin", node.node_id),
        );
    }

    cluster.shutdown().await;
}
