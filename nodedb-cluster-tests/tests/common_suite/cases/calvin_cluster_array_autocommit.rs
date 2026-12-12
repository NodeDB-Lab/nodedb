// SPDX-License-Identifier: BUSL-1.1

//! Multi-shard autocommit `ClusterArrayOp::{Put, Delete}` execution through Calvin.
//!
//! Covers:
//! 1. Multi-shard autocommit `INSERT INTO ARRAY` and `DELETE FROM ARRAY` from
//!    a non-sequencer-leader coordinator advance the sequencer, report exact
//!    pgwire command tags, and converge across all three replicas.
//! 2. Large multi-part `INSERT INTO ARRAY` exceeding both the sequencer's 64
//!    vShard fan-out cap and 1 MiB plan byte cap streams and commits atomically.
//! 3. With `--features failpoints`, a staging failure on one shard's node rolls
//!    back every other shard's cells atomically, leaving zero cells visible.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::cell_tile_prefix;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::array_route::array_vshard_for_tile;
use nodedb_types::config::tuning::ClusterTransportTuning;

use super::calvin_multishard_fixture::{Fixture, tags};
use crate::common::cluster_harness::retriable::is_no_serving_leader;
use crate::common::cluster_harness::shared_steps::{db_detail, fail_stopped, sequencer_admitted};
use crate::common::cluster_harness::{TestCluster, TestClusterNode, wait_for};
use crate::common::pgwire_harness::raw_pgwire::{command_tags, error_sqlstate};

const DOMAIN_MAX: i64 = 16_383;
const TILE_EXTENT: i64 = 8;
const CONVERGE: Duration = Duration::from_secs(15);

fn sequencer_leader(cluster: &TestCluster) -> &TestClusterNode {
    let leader_id = cluster.nodes[0].sequencer_leader();
    cluster
        .nodes
        .iter()
        .find(|n| n.shared.node_id == leader_id)
        .expect("sequencer leader")
}

async fn create_array_and_wait(cluster: &TestCluster, ddl: &str, name: &str) {
    cluster
        .exec_ddl_on_any_leader(ddl)
        .await
        .unwrap_or_else(|e| panic!("{ddl}: {e}"));
    wait_for(
        &format!("all nodes see array {name}"),
        CONVERGE,
        Duration::from_millis(50),
        || {
            cluster.nodes.iter().all(|node| {
                node.shared
                    .array_catalog
                    .read()
                    .map(|cat| cat.lookup_by_name(name).is_some())
                    .unwrap_or(false)
            })
        },
    )
    .await;
}

fn array_routing(node: &TestClusterNode, name: &str) -> (ArraySchema, u8) {
    let entry = node
        .shared
        .array_catalog
        .read()
        .expect("array catalog lock")
        .lookup_by_name(name)
        .unwrap_or_else(|| panic!("missing array {name} in catalog"));
    let schema: ArraySchema = zerompk::from_msgpack(&entry.schema_msgpack).expect("decode schema");
    (schema, entry.prefix_bits)
}

fn route_coord(
    node: &TestClusterNode,
    schema: &ArraySchema,
    prefix_bits: u8,
    x: i64,
) -> (u32, u64) {
    let tile_key = cell_tile_prefix(schema, &[CoordValue::Int64(x)]).expect("tile key");
    let vshard = array_vshard_for_tile(tile_key, prefix_bits).expect("vshard for tile");
    let routing = node
        .shared
        .cluster_routing
        .as_ref()
        .expect("cluster routing")
        .read()
        .expect("routing lock");
    let group = routing.group_for_vshard(vshard).expect("group for vshard");
    (vshard, group)
}

/// Pick `target` coordinates mapping to distinct vShards, covering every group
/// returned first.
fn pick_distinct_vshard_coords(
    node: &TestClusterNode,
    name: &str,
    target: usize,
) -> Vec<(i64, u32, u64)> {
    let (schema, prefix_bits) = array_routing(node, name);
    let mut seen_vshards = BTreeSet::new();
    let mut by_group: BTreeMap<u64, Vec<(i64, u32, u64)>> = BTreeMap::new();
    for x in (0..=DOMAIN_MAX).step_by(TILE_EXTENT as usize) {
        let (vshard, group) = route_coord(node, &schema, prefix_bits, x);
        if seen_vshards.insert(vshard) {
            by_group.entry(group).or_default().push((x, vshard, group));
        }
    }
    let mut picked = Vec::with_capacity(target);
    while picked.len() < target {
        let before = picked.len();
        for group_coords in by_group.values_mut() {
            if let Some(item) = group_coords.pop() {
                picked.push(item);
                if picked.len() == target {
                    break;
                }
            }
        }
        assert!(
            picked.len() > before,
            "needed {target} distinct vShards for {name}, found only {}",
            picked.len()
        );
    }
    picked
}

async fn simple_query_with_retry(
    node: &TestClusterNode,
    sql: &str,
) -> Vec<tokio_postgres::SimpleQueryMessage> {
    let deadline = tokio::time::Instant::now() + CONVERGE;
    loop {
        match node.client.simple_query(sql).await {
            Ok(msgs) => return msgs,
            Err(e) if is_no_serving_leader(&e) && tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{sql}: {}", db_detail(&e)),
        }
    }
}

async fn slice_row_count(node: &TestClusterNode, name: &str) -> usize {
    let sql =
        format!("SELECT * FROM ARRAY_SLICE('{name}', '{{\"x\":[0,{DOMAIN_MAX}]}}', ['v'], 500)");
    simple_query_with_retry(node, &sql)
        .await
        .into_iter()
        .filter(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
        .count()
}

async fn agg_scalar(node: &TestClusterNode, name: &str, attr: &str, op: &str) -> Option<f64> {
    let sql = format!("SELECT * FROM ARRAY_AGG('{name}', '{attr}', '{op}')");
    let rows: Vec<_> = simple_query_with_retry(node, &sql)
        .await
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .collect();
    let text = rows.first()?.get("result")?;
    if text.is_empty() {
        return None;
    }
    Some(
        text.parse()
            .unwrap_or_else(|e| panic!("{sql} = {text}: {e}")),
    )
}

fn assert_no_fail_stop(cluster: &TestCluster) {
    for node in &cluster.nodes {
        assert!(!fail_stopped(node), "node {} fail-stopped", node.node_id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn multishard_autocommit_insert_and_delete_converge_via_calvin() {
    const ARRAY: &str = "calvin_ac_grid";
    let fx = Fixture::from_cluster(TestCluster::spawn_three().await.expect("3-node cluster")).await;
    create_array_and_wait(
        &fx.cluster,
        &format!(
            "CREATE ARRAY {ARRAY} \
             DIMS (x INT64 [0..{DOMAIN_MAX}]) \
             ATTRS (v FLOAT64) \
             TILE_EXTENTS ({TILE_EXTENT}) \
             CELL_ORDER ROW_MAJOR"
        ),
        ARRAY,
    )
    .await;

    let coords = pick_distinct_vshard_coords(fx.coordinator(), ARRAY, 5);
    let groups: BTreeSet<u64> = coords.iter().map(|c| c.2).collect();
    assert!(groups.len() >= 2, "expected coords across multiple groups");

    let leader = sequencer_leader(&fx.cluster);
    let mut conn = fx.coordinator().raw_pgwire().await;

    let insert_sql = format!(
        "INSERT INTO ARRAY {ARRAY} \
         COORDS ({}) VALUES (10.0), \
         COORDS ({}) VALUES (20.0), \
         COORDS ({}) VALUES (30.0), \
         COORDS ({}) VALUES (40.0)",
        coords[0].0, coords[1].0, coords[2].0, coords[3].0,
    );
    let admitted_before = sequencer_admitted(leader);
    assert_eq!(tags(&mut conn, &insert_sql).await, vec!["INSERT 0 4"]);
    assert_eq!(sequencer_admitted(leader), admitted_before + 1);

    fx.converge().await;
    for node in &fx.cluster.nodes {
        assert_eq!(slice_row_count(node, ARRAY).await, 4);
        assert_eq!(agg_scalar(node, ARRAY, "v", "sum").await, Some(100.0));
    }

    // Delete 2 present coords across distinct shards plus 1 absent coord.
    let delete_sql = format!(
        "DELETE FROM ARRAY {ARRAY} WHERE COORDS IN (({}), ({}), ({}))",
        coords[0].0, coords[4].0, coords[2].0,
    );
    let admitted_before = sequencer_admitted(leader);
    assert_eq!(tags(&mut conn, &delete_sql).await, vec!["DELETE 2"]);
    assert_eq!(sequencer_admitted(leader), admitted_before + 1);

    // Re-deleting the same coordinates is admitted through Calvin and removes 0.
    let admitted_before = sequencer_admitted(leader);
    assert_eq!(tags(&mut conn, &delete_sql).await, vec!["DELETE 0"]);
    assert_eq!(sequencer_admitted(leader), admitted_before + 1);

    fx.converge().await;
    for node in &fx.cluster.nodes {
        assert_eq!(slice_row_count(node, ARRAY).await, 2);
        assert_eq!(agg_scalar(node, ARRAY, "v", "sum").await, Some(60.0));
    }
    assert_no_fail_stop(&fx.cluster);
    fx.cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn large_multipart_autocommit_put_commits_atomically_via_calvin() {
    const ARRAY: &str = "calvin_mp_grid";
    const CELL_COUNT: usize = 80;
    const PAD_BYTES: usize = 16_384;

    let cluster = TestCluster::spawn_three_with_tuning(ClusterTransportTuning {
        health_ping_interval_secs: 1,
        election_timeout_min_ms: 2_000,
        election_timeout_max_ms: 4_000,
        ..ClusterTransportTuning::default()
    })
    .await
    .expect("3-node cluster");
    let fx = Fixture::from_cluster(cluster).await;
    create_array_and_wait(
        &fx.cluster,
        &format!(
            "CREATE ARRAY {ARRAY} \
             DIMS (x INT64 [0..{DOMAIN_MAX}]) \
             ATTRS (v INT64, pad STRING) \
             TILE_EXTENTS ({TILE_EXTENT}) \
             CELL_ORDER ROW_MAJOR"
        ),
        ARRAY,
    )
    .await;

    // 80 distinct vShards (> 64 cap) and > 1.3 MiB plan bytes (> 1 MiB cap) force
    // multi-part Calvin streaming from the non-sequencer-leader coordinator.
    let coords = pick_distinct_vshard_coords(fx.coordinator(), ARRAY, CELL_COUNT);
    let pad = "p".repeat(PAD_BYTES);
    let values: Vec<String> = coords
        .iter()
        .enumerate()
        .map(|(idx, (x, _, _))| format!("COORDS ({x}) VALUES ({idx}, '{pad}')"))
        .collect();
    let sql = format!("INSERT INTO ARRAY {ARRAY} {}", values.join(", "));

    let leader = sequencer_leader(&fx.cluster);
    let admitted_before = sequencer_admitted(leader);
    let mut conn = fx.coordinator().raw_pgwire().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let msgs = loop {
        match conn.try_simple_query(&sql).await {
            Ok(msgs) => break msgs,
            Err(body) if tokio::time::Instant::now() < deadline => {
                let state = error_sqlstate(&body);
                let text = String::from_utf8_lossy(&body);
                if state.as_deref() == Some("40001")
                    || text.contains("no serving leader")
                    || text.contains("not leader")
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                panic!("INSERT INTO ARRAY failed: {text}");
            }
            Err(body) => panic!(
                "INSERT INTO ARRAY failed: {}",
                String::from_utf8_lossy(&body)
            ),
        }
    };
    assert_eq!(command_tags(&msgs), vec![format!("INSERT 0 {CELL_COUNT}")]);
    assert!(sequencer_admitted(leader) > admitted_before);

    fx.converge().await;
    let expected_sum: f64 = (0..CELL_COUNT).sum::<usize>() as f64;
    for node in &fx.cluster.nodes {
        assert_eq!(slice_row_count(node, ARRAY).await, CELL_COUNT);
        assert_eq!(
            agg_scalar(node, ARRAY, "v", "count").await,
            Some(CELL_COUNT as f64)
        );
        assert_eq!(
            agg_scalar(node, ARRAY, "v", "sum").await,
            Some(expected_sum)
        );
    }
    assert_no_fail_stop(&fx.cluster);
    fx.cluster.shutdown().await;
}

#[cfg(feature = "failpoints")]
mod failpoint_atomicity {
    use nodedb_test_support::fail_point::{FailAction, FailGuard};

    use super::*;

    async fn sole_replica_of_group(cluster: &TestCluster, group_id: u64) -> u64 {
        wait_for(
            &format!("exactly one node replicates group {group_id}"),
            CONVERGE,
            Duration::from_millis(50),
            || {
                cluster
                    .nodes
                    .iter()
                    .filter(|n| n.replicates_data_group(group_id))
                    .count()
                    == 1
            },
        )
        .await;
        cluster
            .nodes
            .iter()
            .find(|n| n.replicates_data_group(group_id))
            .expect("group replica")
            .node_id
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn multishard_autocommit_put_aborts_atomically_on_shard_failure() {
        const ARRAY: &str = "calvin_atomic_abort_grid";
        let cluster = TestCluster::spawn_three_with_replication_factor(1)
            .await
            .expect("3-node RF1 cluster");
        let fx = Fixture::from_cluster(cluster).await;
        create_array_and_wait(
            &fx.cluster,
            &format!(
                "CREATE ARRAY {ARRAY} \
                 DIMS (x INT64 [0..{DOMAIN_MAX}]) \
                 ATTRS (v FLOAT64) \
                 TILE_EXTENTS ({TILE_EXTENT}) \
                 CELL_ORDER ROW_MAJOR"
            ),
            ARRAY,
        )
        .await;

        let coords = pick_distinct_vshard_coords(fx.coordinator(), ARRAY, 4);
        let group_a = coords[0].2;
        let group_b = coords
            .iter()
            .find(|c| c.2 != group_a)
            .expect("coord on distinct group")
            .2;
        let owner_a = sole_replica_of_group(&fx.cluster, group_a).await;
        let owner_b = sole_replica_of_group(&fx.cluster, group_b).await;
        assert_ne!(
            owner_a, owner_b,
            "RF1 groups {group_a} and {group_b} should live on distinct nodes"
        );

        let coord_a = coords.iter().find(|c| c.2 == group_a).expect("coord_a").0;
        let coord_b = coords.iter().find(|c| c.2 == group_b).expect("coord_b").0;
        let insert_sql = format!(
            "INSERT INTO ARRAY {ARRAY} COORDS ({coord_a}) VALUES (10.0), COORDS ({coord_b}) VALUES (20.0)"
        );

        let mut conn = fx.coordinator().raw_pgwire().await;
        {
            let _fail = FailGuard::for_node(
                owner_b,
                "calvin_static::during_overlay_stage",
                FailAction::Panic,
            );
            conn.try_simple_query(&insert_sql)
                .await
                .expect_err("shard staging panic must abort the whole autocommit array insert");
        }

        fx.converge().await;
        for node in &fx.cluster.nodes {
            assert_eq!(
                slice_row_count(node, ARRAY).await,
                0,
                "aborted multi-shard insert must leave zero cells on node {}",
                node.node_id
            );
        }

        // Retrying after clearing the fault succeeds cleanly across both nodes.
        assert_eq!(tags(&mut conn, &insert_sql).await, vec!["INSERT 0 2"]);
        fx.converge().await;
        for node in &fx.cluster.nodes {
            assert_eq!(slice_row_count(node, ARRAY).await, 2);
            assert_eq!(agg_scalar(node, ARRAY, "v", "sum").await, Some(30.0));
        }
        assert_no_fail_stop(&fx.cluster);
        fx.cluster.shutdown().await;
    }
}
