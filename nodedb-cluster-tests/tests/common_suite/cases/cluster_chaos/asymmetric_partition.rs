// SPDX-License-Identifier: BUSL-1.1

//! Asymmetric network partition chaos tests:
//! 1. Leader A can reach B, cannot reach C, and C cannot reach A -> {A, B}
//!    maintains quorum, commits writes during partition, heals, and converges
//!    all 3 nodes with zero lost committed writes.
//! 2. One-way link drop (A -> B open, B -> A severed, A <-> C severed, B <-> C
//!    open) -> A loses check-quorum and steps down, {B, C} elects a majority
//!    leader and commits writes, heals, and converges all 3 nodes.

use std::collections::BTreeMap;

use super::helpers::{
    CONVERGE, assert_all_replicas_converged, assert_contains_all, exec_retrying_transient,
    local_doc_and_kv_state, query_pairs, wait_collection_leader_among, wait_collections_ready,
    wait_new_leaders_on_survivors, wait_quorum_applied,
};
use crate::common::cluster_harness::TestCluster;
use crate::common::cluster_harness::shared_steps::{group_of, leader_index_of, leader_of};

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn asymmetric_partition_majority_commits_and_heals() {
    const COLL: &str = "chaos_asym_docs";
    let cluster = TestCluster::spawn_three().await.expect("3-node cluster");
    cluster
        .exec_ddl_on_any_leader(&format!(
            "CREATE COLLECTION {COLL} (id TEXT PRIMARY KEY, val TEXT)"
        ))
        .await
        .expect("create collection");
    wait_collections_ready(&cluster, &[COLL], 1).await;

    let mut expected = BTreeMap::new();
    for i in 0..4 {
        let id = format!("base_{i}");
        let val = format!("v_base_{i}");
        exec_retrying_transient(
            &cluster.nodes[0].client,
            "seed baseline row",
            &format!("INSERT INTO {COLL} (id, val) VALUES ('{id}', '{val}')"),
            CONVERGE,
        )
        .await;
        expected.insert(id, val);
    }
    cluster.wait_for_full_apply_convergence(CONVERGE).await;

    let a_idx = leader_index_of(&cluster, COLL);
    let a_id = cluster.nodes[a_idx].node_id;
    let meta_leader = cluster.nodes[0].metadata_group_leader();
    // Pick C != A and C != metadata_leader so the {A, B} majority side always
    // retains a connected metadata leader and valid authorization leases.
    let c_idx = (0..cluster.nodes.len())
        .find(|&idx| idx != a_idx && cluster.nodes[idx].node_id != meta_leader)
        .expect("at least one non-data-leader node does not lead metadata");
    let b_idx = (0..cluster.nodes.len())
        .find(|&idx| idx != a_idx && idx != c_idx)
        .expect("third node B exists");
    let c_id = cluster.nodes[c_idx].node_id;

    // Asymmetric partition: A <-> B and B <-> C stay open; A <-> C is severed.
    cluster.sever_bidirectional(a_id, c_id);

    let data_group = group_of(&cluster.nodes[a_idx], COLL);
    for i in 0..8 {
        let id = format!("part_{i}");
        let val = format!("v_part_{i}");
        let client = if i % 2 == 0 {
            &cluster.nodes[a_idx].client
        } else {
            &cluster.nodes[b_idx].client
        };
        exec_retrying_transient(
            client,
            "majority partition write",
            &format!("INSERT INTO {COLL} (id, val) VALUES ('{id}', '{val}')"),
            CONVERGE,
        )
        .await;
        expected.insert(id, val);
    }

    assert_eq!(
        leader_of(&cluster.nodes[a_idx], data_group),
        a_id,
        "leader A must keep data-group leadership with quorum {{A, B}}"
    );
    wait_quorum_applied(&[&cluster.nodes[a_idx], &cluster.nodes[b_idx]], CONVERGE).await;

    // Surviving majority {A, B} serves all 12 committed rows while C lags.
    let select_sql = format!("SELECT id, val FROM {COLL} ORDER BY id");
    for idx in [a_idx, b_idx] {
        let rows = query_pairs(&cluster.nodes[idx].client, &select_sql).await;
        assert_contains_all(
            &rows,
            &expected,
            &format!("partitioned majority node {}", cluster.nodes[idx].node_id),
        );
    }
    let (c_docs_during_partition, _) =
        local_doc_and_kv_state(&cluster.nodes[c_idx], &[COLL], &[]).await;
    assert_eq!(
        c_docs_during_partition.len(),
        4,
        "isolated replica C must not hold writes committed while severed from leader A"
    );

    // Heal A <-> C and confirm all 3 nodes converge with zero lost writes.
    cluster.heal_bidirectional(a_id, c_id);
    cluster.wait_for_full_apply_convergence(CONVERGE).await;
    cluster.wait_for_authorization_leases().await;
    assert_all_replicas_converged(&cluster, &[COLL], &[]).await;

    for node in &cluster.nodes {
        let rows = query_pairs(&node.client, &select_sql).await;
        assert_eq!(rows.len(), expected.len());
        assert_contains_all(&rows, &expected, &format!("healed node {}", node.node_id));
    }

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn one_way_link_drop_elects_majority_and_converges() {
    const COLL: &str = "chaos_oneway_docs";
    let cluster = TestCluster::spawn_three().await.expect("3-node cluster");
    cluster
        .exec_ddl_on_any_leader(&format!(
            "CREATE COLLECTION {COLL} (id TEXT PRIMARY KEY, val TEXT)"
        ))
        .await
        .expect("create collection");
    wait_collections_ready(&cluster, &[COLL], 1).await;

    let mut expected = BTreeMap::new();
    for i in 0..3 {
        let id = format!("seed_{i}");
        let val = format!("v_seed_{i}");
        exec_retrying_transient(
            &cluster.nodes[0].client,
            "seed baseline row",
            &format!("INSERT INTO {COLL} (id, val) VALUES ('{id}', '{val}')"),
            CONVERGE,
        )
        .await;
        expected.insert(id, val);
    }
    cluster.wait_for_full_apply_convergence(CONVERGE).await;

    let a_idx = leader_index_of(&cluster, COLL);
    let b_idx = (a_idx + 1) % 3;
    let c_idx = (a_idx + 2) % 3;
    let a_id = cluster.nodes[a_idx].node_id;
    let b_id = cluster.nodes[b_idx].node_id;
    let c_id = cluster.nodes[c_idx].node_id;

    // One-way link drop: A can send to B, B cannot reply/send to A, and
    // A <-> C is cut in both directions. B <-> C remains healthy.
    cluster.sever_link(b_id, a_id);
    cluster.sever_bidirectional(a_id, c_id);

    let new_leader = wait_collection_leader_among(
        &[&cluster.nodes[b_idx], &cluster.nodes[c_idx]],
        COLL,
        a_id,
        CONVERGE,
    )
    .await;
    assert_ne!(new_leader, a_id);
    wait_new_leaders_on_survivors(
        &[&cluster.nodes[b_idx], &cluster.nodes[c_idx]],
        a_id,
        CONVERGE,
    )
    .await;

    for i in 0..8 {
        let id = format!("ow_{i}");
        let val = format!("v_ow_{i}");
        let client = if i % 2 == 0 {
            &cluster.nodes[b_idx].client
        } else {
            &cluster.nodes[c_idx].client
        };
        exec_retrying_transient(
            client,
            "majority write under one-way partition",
            &format!("INSERT INTO {COLL} (id, val) VALUES ('{id}', '{val}')"),
            CONVERGE,
        )
        .await;
        expected.insert(id, val);
    }

    wait_quorum_applied(&[&cluster.nodes[b_idx], &cluster.nodes[c_idx]], CONVERGE).await;
    let select_sql = format!("SELECT id, val FROM {COLL} ORDER BY id");
    for idx in [b_idx, c_idx] {
        let rows = query_pairs(&cluster.nodes[idx].client, &select_sql).await;
        assert_contains_all(
            &rows,
            &expected,
            &format!("survivor node {}", cluster.nodes[idx].node_id),
        );
    }
    let (a_docs_during_partition, _) =
        local_doc_and_kv_state(&cluster.nodes[a_idx], &[COLL], &[]).await;
    assert_eq!(
        a_docs_during_partition.len(),
        3,
        "deposed leader A must not hold writes committed on {{B, C}}"
    );

    cluster.clear_faults();
    cluster.wait_for_full_apply_convergence(CONVERGE).await;
    cluster.wait_for_authorization_leases().await;
    assert_all_replicas_converged(&cluster, &[COLL], &[]).await;

    for node in &cluster.nodes {
        let rows = query_pairs(&node.client, &select_sql).await;
        assert_eq!(rows.len(), expected.len());
        assert_contains_all(&rows, &expected, &format!("rejoined node {}", node.node_id));
    }

    cluster.shutdown().await;
}
