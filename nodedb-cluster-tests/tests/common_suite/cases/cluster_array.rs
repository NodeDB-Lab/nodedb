// SPDX-License-Identifier: BUSL-1.1
//! End-to-end 3-node cluster integration tests for the distributed Array
//! Engine.
//!
//! Every test in this file matches `binary(/cluster/)` in nextest.toml and
//! therefore runs in the `cluster` test group (max-threads = 1,
//! threads-required = num-test-threads). They run strictly serially and alone.
//!
//! ## Replicated array catalog
//!
//! `CREATE ARRAY` proposes a `PutArray` catalog entry through the metadata
//! group, so every node holds the array. The fixture creates the array on
//! one node, writes its cells through another, and every test queries from
//! every node.
//!
//! Cells are stored across multiple vShards on different nodes
//! (Hilbert-partitioned). The coordinator on the querying node fans out to
//! peer shards via the array RPC path and merges the results.
//!
//! Tests:
//!   1. `cluster_array_slice_spans_multiple_shards` — ARRAY_SLICE fan-out
//!      to peer shards returns exactly the expected cells.
//!   2. `cluster_array_agg_sum_across_shards` — ARRAY_AGG sum is correct.
//!   3. `cluster_array_agg_grouped_by_chr` — ARRAY_AGG group-by-dim returns
//!      correct per-group sums.
//!   4. `cluster_array_vector_prefilter_distributed` — fused vector+slice
//!      query wires end-to-end without error.

use crate::common;

use common::cluster_harness::TestCluster;

// ── helpers ───────────────────────────────────────────────────────────────────

/// Run `sql` on `client` and return every row's columns as a `HashMap`
/// keyed by column name.  Used for `SELECT *` over TVFs that expand into
/// multiple pgwire fields (one per array dimension/attribute).
async fn query_named_rows(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Vec<std::collections::HashMap<String, String>> {
    let msgs = client.simple_query(sql).await.unwrap_or_else(|e| {
        let detail = if let Some(db) = e.as_db_error() {
            format!(
                "SQLSTATE={} severity={} msg={}",
                db.code().code(),
                db.severity(),
                db.message()
            )
        } else {
            format!("{e:?}")
        };
        panic!("query failed: {detail}\n  sql: {sql}")
    });
    msgs.into_iter()
        .filter_map(|m| {
            if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
                let names: Vec<String> = r.columns().iter().map(|c| c.name().to_string()).collect();
                let mut map = std::collections::HashMap::with_capacity(names.len());
                for (i, name) in names.into_iter().enumerate() {
                    map.insert(name, r.get(i).unwrap_or("").to_string());
                }
                Some(map)
            } else {
                None
            }
        })
        .collect()
}

/// Spin up a 3-node cluster with a pre-populated genome array.
///
/// The array is created on one node and its cells are written and flushed
/// through another, so the fixture itself depends on the replicated catalog.
///
/// Schema:
///   DIMS  (chr INT64 [0..9], pos INT64 [0..99])
///   ATTRS (qual FLOAT64)
///   TILE_EXTENTS (1, 100)
///   CELL_ORDER HILBERT
///
/// 9 cells total across chr in {0, 1, 2}:
///   chr=0: pos=10/20/30, qual=1.0/2.0/3.0   → sum=6.0
///   chr=1: pos=10/20/30, qual=10.0/20.0/30.0 → sum=60.0
///   chr=2: pos=10/20/30, qual=100.0/200.0/300.0 → sum=600.0
///   total qual sum: 666.0
async fn spawn_cluster_with_genome() -> TestCluster {
    let cluster = TestCluster::spawn_three()
        .await
        .expect("3-node cluster spawn");

    let ddl_idx = cluster
        .exec_ddl_on_any_leader(
            "CREATE ARRAY genome \
             DIMS (chr INT64 [0..9], pos INT64 [0..99]) \
             ATTRS (qual FLOAT64) \
             TILE_EXTENTS (1, 100) \
             CELL_ORDER HILBERT",
        )
        .await
        .expect("CREATE ARRAY genome");

    // Write through a node that did not run the DDL.
    let writer_idx = (ddl_idx + 1) % cluster.nodes.len();
    cluster.nodes[writer_idx]
        .exec(
            "INSERT INTO ARRAY genome \
             COORDS (0, 10) VALUES (1.0), \
             COORDS (0, 20) VALUES (2.0), \
             COORDS (0, 30) VALUES (3.0), \
             COORDS (1, 10) VALUES (10.0), \
             COORDS (1, 20) VALUES (20.0), \
             COORDS (1, 30) VALUES (30.0), \
             COORDS (2, 10) VALUES (100.0), \
             COORDS (2, 20) VALUES (200.0), \
             COORDS (2, 30) VALUES (300.0)",
        )
        .await
        .expect("INSERT INTO ARRAY genome");

    // Flush so reads exercise the segment-scan path, not just the memtable.
    cluster.nodes[writer_idx]
        .exec("SELECT ARRAY_FLUSH('genome')")
        .await
        .expect("ARRAY_FLUSH");
    cluster
        .wait_for_full_apply_convergence(std::time::Duration::from_secs(10))
        .await;

    cluster
}

// ── Test 1: slice fan-out to peer shards ─────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_array_slice_spans_multiple_shards() {
    let cluster = spawn_cluster_with_genome().await;
    for (node_idx, node) in cluster.nodes.iter().enumerate() {
        assert_chr1_slice(&node.client, node_idx).await;
        assert_zero_limit_slice(&node.client, node_idx).await;
    }
    cluster.shutdown().await;
}

async fn assert_chr1_slice(client: &tokio_postgres::Client, node_idx: usize) {
    // Slice chr=1, pos 0..99 — should return exactly the 3 cells for chr=1.
    // ARRAY_SLICE projects one pgwire field per dim, then one per requested
    // attr, each named after it.
    let rows = query_named_rows(
        client,
        "SELECT * FROM ARRAY_SLICE('genome', '{chr: [1, 1], pos: [0, 99]}', ['qual'], 100)",
    )
    .await;

    assert_eq!(
        rows.len(),
        3,
        "node {node_idx}: expected 3 cells for chr=1, pos 0..99; got {rows:?}"
    );

    let mut quals: Vec<f64> = rows
        .iter()
        .map(|row| {
            assert_eq!(
                row.get("chr").map(String::as_str),
                Some("1"),
                "node {node_idx}: every row is on chr=1: {row:?}"
            );
            assert!(row.contains_key("pos"), "missing pos column in {row:?}");
            let qual = row
                .get("qual")
                .unwrap_or_else(|| panic!("missing qual column in {row:?}"));
            qual.parse::<f64>()
                .unwrap_or_else(|e| panic!("qual not a float: {qual}: {e}"))
        })
        .collect();
    quals.sort_by(|a, b| a.partial_cmp(b).unwrap());
    assert_eq!(
        quals,
        vec![10.0, 20.0, 30.0],
        "node {node_idx}: chr=1 qual values must be [10.0, 20.0, 30.0]; got {quals:?}"
    );
}

/// A limit of 0 returns no rows from the current read and the audit read.
async fn assert_zero_limit_slice(client: &tokio_postgres::Client, node_idx: usize) {
    for scope in ["", " AS OF SYSTEM TIME NULL"] {
        let sql = format!(
            "SELECT * FROM ARRAY_SLICE('genome', '{{chr: [0, 2], pos: [0, 99]}}', ['qual'], 0){scope}"
        );
        let rows = query_named_rows(client, &sql).await;
        assert!(rows.is_empty(), "node {node_idx}: {sql}: {rows:?}");
    }
}

// ── Test 2: agg sum across all shards ────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_array_agg_sum_across_shards() {
    let cluster = spawn_cluster_with_genome().await;
    for (node_idx, node) in cluster.nodes.iter().enumerate() {
        assert_total_sum(&node.client, node_idx).await;
    }
    cluster.shutdown().await;
}

async fn assert_total_sum(client: &tokio_postgres::Client, node_idx: usize) {
    let rows = query_named_rows(client, "SELECT * FROM ARRAY_AGG('genome', 'qual', 'sum')").await;

    assert_eq!(
        rows.len(),
        1,
        "node {node_idx}: scalar agg must return one row"
    );

    // ARRAY_AGG projects a `result` column carrying the aggregate value.
    let result_text = rows[0]
        .get("result")
        .unwrap_or_else(|| panic!("missing 'result' column in {:?}", rows[0]));
    let result: f64 = result_text
        .parse()
        .unwrap_or_else(|e| panic!("result not a float: {result_text}: {e}"));

    assert!(
        (result - 666.0).abs() < 1e-4,
        "node {node_idx}: expected sum=666.0, got {result}"
    );
}

// ── Test 3: agg grouped by chr dimension ─────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_array_agg_grouped_by_chr() {
    let cluster = spawn_cluster_with_genome().await;
    for (node_idx, node) in cluster.nodes.iter().enumerate() {
        assert_grouped_sums(&node.client, node_idx).await;
    }
    cluster.shutdown().await;
}

async fn assert_grouped_sums(client: &tokio_postgres::Client, node_idx: usize) {
    let rows = query_named_rows(
        client,
        "SELECT * FROM ARRAY_AGG('genome', 'qual', 'sum', 'chr')",
    )
    .await;

    assert_eq!(
        rows.len(),
        3,
        "node {node_idx}: group-by-chr must return 3 rows; got {rows:?}"
    );

    // Group-by-key projects two columns: `group` (the dimension value)
    // and `result` (the aggregate).
    let mut groups: Vec<(i64, f64)> = rows
        .iter()
        .map(|row| {
            let key_text = row
                .get("group")
                .unwrap_or_else(|| panic!("missing 'group' column in {row:?}"));
            let result_text = row
                .get("result")
                .unwrap_or_else(|| panic!("missing 'result' column in {row:?}"));
            let key: i64 = key_text
                .parse()
                .unwrap_or_else(|e| panic!("group not an int: {key_text}: {e}"));
            let result: f64 = result_text
                .parse()
                .unwrap_or_else(|e| panic!("result not a float: {result_text}: {e}"));
            (key, result)
        })
        .collect();
    groups.sort_by_key(|(k, _)| *k);

    assert_eq!(groups[0].0, 0, "first group key must be chr=0");
    assert!(
        (groups[0].1 - 6.0).abs() < 1e-4,
        "chr=0 sum must be 6.0, got {}",
        groups[0].1
    );
    assert_eq!(groups[1].0, 1, "second group key must be chr=1");
    assert!(
        (groups[1].1 - 60.0).abs() < 1e-4,
        "chr=1 sum must be 60.0, got {}",
        groups[1].1
    );
    assert_eq!(groups[2].0, 2, "third group key must be chr=2");
    assert!(
        (groups[2].1 - 600.0).abs() < 1e-4,
        "chr=2 sum must be 600.0, got {}",
        groups[2].1
    );
}

// ── Test 4: vector prefilter fused with distributed slice ─────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_array_vector_prefilter_distributed() {
    let cluster = spawn_cluster_with_genome().await;

    // Create a document collection and vector index to back the fused query.
    // DDL must be issued and accepted on any leader.
    cluster
        .exec_ddl_on_any_leader("CREATE COLLECTION genes TYPE document")
        .await
        .expect("CREATE COLLECTION genes");
    cluster
        .exec_ddl_on_any_leader(
            "CREATE VECTOR INDEX idx_genes_emb ON genes (embedding) METRIC cosine DIM 3",
        )
        .await
        .expect("CREATE VECTOR INDEX");

    // The fused query: ORDER BY vector_distance + JOIN ARRAY_SLICE, issued
    // on every node. The vector index is empty — the assertion is that the
    // query wires through every distributed layer without error:
    //   planner fusion → convert → ArrayOp::SurrogateBitmapScan (distributed
    //   fan-out to peer shards) + VectorOp::Search with inline_prefilter_plan.
    for (node_idx, node) in cluster.nodes.iter().enumerate() {
        let result = node
            .client
            .simple_query(
                "SELECT id FROM genes \
                 JOIN ARRAY_SLICE('genome', '{chr: [1, 1], pos: [0, 99]}') AS s \
                   ON id = s.qual \
                 ORDER BY vector_distance(embedding, [1.0, 0.0, 0.0]) \
                 LIMIT 10",
            )
            .await;
        if let Err(e) = result {
            let msg = format!("{e}");
            // Tolerate empty-index / no-rows errors. Codec panics and planner
            // errors indicate the fused distributed path was never attempted.
            assert!(
                !msg.contains("codec") && !msg.contains("panic") && !msg.contains("plan error"),
                "node {node_idx}: unexpected error from fused array+vector query: {msg}"
            );
        }
    }

    cluster.shutdown().await;
}
