// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire tests for GitHub issue #517: parallel edges (directed
//! multigraph) with independent edge IDs, properties, weights, RYOW
//! transactions, bitemporal version chains, targeted deletion, shortest path,
//! degree/PageRank, graph stats, and WAL replay across server restart.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64
}

async fn tick() {
    tokio::time::sleep(Duration::from_millis(50)).await;
}

async fn affected(server: &TestServer, sql: &str) -> u64 {
    let msgs = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    for msg in msgs {
        if let SimpleQueryMessage::CommandComplete(n) = msg {
            return n;
        }
    }
    panic!("missing command complete tag for: {sql}");
}

async fn restart(server: TestServer) -> (TestServer, impl Sized) {
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    TestServer::open_on_path(dir).await
}

fn stats_row<'a>(rows: &'a [Vec<String>], collection: &str) -> (i64, i64, i64, &'a str) {
    rows.iter()
        .find(|r| r[0] == collection)
        .map(|r| {
            (
                r[1].parse::<i64>().expect("node_count"),
                r[2].parse::<i64>().expect("edge_count"),
                r[3].parse::<i64>().expect("distinct_label_count"),
                r[4].as_str(),
            )
        })
        .unwrap_or_else(|| panic!("missing stats row for '{collection}': {rows:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_edges_coexist_match_id_and_targeted_delete() {
    let server = TestServer::start_multicores(2).await;
    server.exec("CREATE COLLECTION orders").await.unwrap();
    server
        .exec("INSERT INTO orders { id: 'alice', name: 'Alice' }")
        .await
        .unwrap();
    server
        .exec("INSERT INTO orders { id: 'laptop', name: 'ProBook' }")
        .await
        .unwrap();

    // Insert parallel edges with explicit IDs and ID AUTO, plus omitted ID simple edges.
    for sql in [
        "GRAPH INSERT EDGE IN 'orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'purchase-001' WEIGHT 10.0 PROPERTIES { when: '2026-01-01', price: 1200 }",
        "GRAPH INSERT EDGE IN 'orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'purchase-002' WEIGHT 2.0 PROPERTIES { when: '2026-02-01', price: 1350 }",
        "GRAPH INSERT EDGE IN 'orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID AUTO PROPERTIES { when: '2026-03-01', price: 1500 }",
        "GRAPH INSERT EDGE IN 'orders' FROM 'bob' TO 'mouse' TYPE 'BUYS' PROPERTIES { when: '2026-01-10', price: 20 }",
        "GRAPH INSERT EDGE IN 'orders' FROM 'bob' TO 'mouse' TYPE 'BUYS' PROPERTIES { when: '2026-01-15', price: 25 }",
    ] {
        assert_eq!(affected(&server, sql).await, 1);
    }

    // All three alice->laptop edges coexist with independent properties.
    let all = server
        .query_rows(
            "MATCH (a)-[r:BUYS]->(b) IN 'orders' WHERE a = 'alice' \
             RETURN a.name, id(r) AS purchase_id, r.when, r.price ORDER BY r.price",
        )
        .await
        .unwrap();
    assert_eq!(all.len(), 3, "expected 3 parallel edges: {all:?}");
    assert_eq!(all[0], vec!["Alice", "purchase-001", "2026-01-01", "1200"]);
    assert_eq!(all[1], vec!["Alice", "purchase-002", "2026-02-01", "1350"]);
    let auto_id = &all[2][1];
    assert_eq!(auto_id.len(), 36, "ID AUTO should produce UUID: {auto_id}");
    assert!(auto_id != "purchase-001" && auto_id != "purchase-002");
    assert_eq!(all[2][2], "2026-03-01");
    assert_eq!(all[2][3], "1500");

    // Targeted WHERE id(r) filter selects a single parallel edge.
    let filtered = server
        .query_rows(
            "MATCH (a)-[r:BUYS]->(b) IN 'orders' WHERE id(r) = 'purchase-001' \
             RETURN id(r), r.when, r.price",
        )
        .await
        .unwrap();
    assert_eq!(filtered, vec![vec!["purchase-001", "2026-01-01", "1200"]]);

    // Simple edge (no ID) preserves upsert semantics: 1 edge for bob->mouse with price 25.
    let simple = server
        .query_rows(
            "MATCH (a)-[r:BUYS]->(b) IN 'orders' WHERE a = 'bob' \
             RETURN id(r), r.when, r.price",
        )
        .await
        .unwrap();
    assert_eq!(simple, vec![vec!["", "2026-01-15", "25"]]);

    // Anonymous edge preserves multiplicity in RETURN, while DISTINCT collapses equal visible rows.
    let anon = server
        .query_rows("MATCH (a)-[:BUYS]->(b) IN 'orders' WHERE a = 'alice' RETURN b")
        .await
        .unwrap();
    assert_eq!(anon.len(), 3, "anonymous parallel edges stay 3 rows");
    let anon_distinct = server
        .query_rows("MATCH (a)-[:BUYS]->(b) IN 'orders' WHERE a = 'alice' RETURN DISTINCT b")
        .await
        .unwrap();
    assert_eq!(anon_distinct, vec![vec!["laptop"]]);

    // TRAIL 5-tuple dedup prevents traversing the same parallel edge twice,
    // while allowing alice -[p1]-> laptop -[p2]-> alice across distinct IDs.
    let trail_pairs = server
        .query_rows(
            "MATCH (a)-[r1:BUYS]->(b)<-[r2:BUYS]-(c) IN 'orders' \
             WHERE a = 'alice' AND id(r1) = 'purchase-001' \
             RETURN id(r1), id(r2) ORDER BY id(r2)",
        )
        .await
        .unwrap();
    assert!(
        !trail_pairs.iter().any(|row| row[1] == "purchase-001"),
        "TRAIL must not reuse purchase-001 in same chain: {trail_pairs:?}"
    );
    assert_eq!(
        trail_pairs.len(),
        2,
        "TRAIL must keep sibling parallel edges p2 + auto: {trail_pairs:?}"
    );

    // Targeted delete removes only purchase-001, leaving purchase-002 and auto intact.
    assert_eq!(
        affected(
            &server,
            "GRAPH DELETE EDGE IN 'orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'purchase-001'",
        )
        .await,
        1
    );
    assert_eq!(
        affected(
            &server,
            "GRAPH DELETE EDGE IN 'orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'purchase-001'",
        )
        .await,
        0
    );
    let remaining = server
        .query_rows(
            "MATCH (a)-[r:BUYS]->(b) IN 'orders' WHERE a = 'alice' \
             RETURN id(r) ORDER BY r.price",
        )
        .await
        .unwrap();
    assert_eq!(
        remaining,
        vec![vec!["purchase-002".to_string()], vec![auto_id.clone()]]
    );

    // Deleting omitted ID removes only the default '' simple edge and leaves explicit sibling.
    server
        .exec("GRAPH INSERT EDGE IN 'orders' FROM 'bob' TO 'mouse' TYPE 'BUYS' ID 'extra'")
        .await
        .unwrap();
    assert_eq!(
        affected(
            &server,
            "GRAPH DELETE EDGE IN 'orders' FROM 'bob' TO 'mouse' TYPE 'BUYS'",
        )
        .await,
        1
    );
    let bob_after = server
        .query_rows("MATCH (a)-[r:BUYS]->(b) IN 'orders' WHERE a = 'bob' RETURN id(r)")
        .await
        .unwrap();
    assert_eq!(bob_after, vec![vec!["extra"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_edges_ryow_transactions_commit_and_rollback() {
    let server = TestServer::start_multicores(2).await;
    server.exec("CREATE COLLECTION tx_orders").await.unwrap();
    server
        .exec(
            "GRAPH INSERT EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'base-1' PROPERTIES { price: 100 }",
        )
        .await
        .unwrap();
    server
        .exec(
            "GRAPH INSERT EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'base-2' PROPERTIES { price: 200 }",
        )
        .await
        .unwrap();

    // BEGIN -> insert tx-p3, delete base-1, verify RYOW via MATCH + GRAPH NEIGHBORS -> ROLLBACK.
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "GRAPH INSERT EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'tx-p3' PROPERTIES { price: 300 }",
        )
        .await
        .unwrap();
    server
        .exec("GRAPH DELETE EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'base-1'")
        .await
        .unwrap();

    let in_tx = server
        .query_rows("MATCH (a)-[r:BUYS]->(b) IN 'tx_orders' RETURN id(r), r.price ORDER BY id(r)")
        .await
        .unwrap();
    assert_eq!(
        in_tx,
        vec![vec!["base-2", "200"], vec!["tx-p3", "300"]],
        "in-tx MATCH must reflect staged insert + targeted delete"
    );
    let in_tx_nbr = server
        .query_text("GRAPH NEIGHBORS IN 'tx_orders' OF 'alice' LABEL 'BUYS' DIRECTION out")
        .await
        .unwrap()
        .join("");
    assert!(
        in_tx_nbr.contains("tx-p3")
            && in_tx_nbr.contains("base-2")
            && !in_tx_nbr.contains("base-1"),
        "in-tx GRAPH NEIGHBORS must carry surviving parallel edge IDs only: {in_tx_nbr}"
    );

    server.exec("ROLLBACK").await.unwrap();
    let after_rollback = server
        .query_rows("MATCH (a)-[r:BUYS]->(b) IN 'tx_orders' RETURN id(r), r.price ORDER BY id(r)")
        .await
        .unwrap();
    assert_eq!(
        after_rollback,
        vec![vec!["base-1", "100"], vec!["base-2", "200"]]
    );

    // BEGIN -> insert tx-commit + delete base-1 -> COMMIT.
    server.exec("BEGIN").await.unwrap();
    server
        .exec(
            "GRAPH INSERT EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'tx-commit' PROPERTIES { price: 400 }",
        )
        .await
        .unwrap();
    server
        .exec("GRAPH DELETE EDGE IN 'tx_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'base-1'")
        .await
        .unwrap();
    server.exec("COMMIT").await.unwrap();

    let committed = server
        .query_rows("MATCH (a)-[r:BUYS]->(b) IN 'tx_orders' RETURN id(r), r.price ORDER BY id(r)")
        .await
        .unwrap();
    assert_eq!(
        committed,
        vec![vec!["base-2", "200"], vec!["tx-commit", "400"]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_edges_have_independent_bitemporal_version_chains() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION bt_orders WITH (bitemporal=true)")
        .await
        .unwrap();

    // Version 1 of p1 and p2 across distinct valid-time windows.
    server
        .exec(
            "GRAPH INSERT EDGE IN 'bt_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'p1' PROPERTIES { price: 100 } VALID_TIME 1000 UNTIL 3000",
        )
        .await
        .unwrap();
    server
        .exec(
            "GRAPH INSERT EDGE IN 'bt_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'p2' PROPERTIES { price: 200 } VALID_TIME 2000",
        )
        .await
        .unwrap();
    tick().await;
    let cut1 = now_ms();
    tick().await;

    // Update only p1; p2 must remain untouched.
    server
        .exec(
            "GRAPH INSERT EDGE IN 'bt_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' \
             ID 'p1' PROPERTIES { price: 150 } VALID_TIME 1000 UNTIL 3000",
        )
        .await
        .unwrap();
    tick().await;
    let cut2 = now_ms();
    tick().await;

    // Delete only p1; p2 must still survive currently, while cut1/cut2 reflect history.
    server
        .exec("GRAPH DELETE EDGE IN 'bt_orders' FROM 'alice' TO 'laptop' TYPE 'BUYS' ID 'p1'")
        .await
        .unwrap();

    let at_cut1 = server
        .query_rows(&format!(
            "MATCH (a)-[r:BUYS]->(b) IN 'bt_orders' AS OF SYSTEM TIME {cut1} \
             RETURN id(r), r.price ORDER BY id(r)"
        ))
        .await
        .unwrap();
    assert_eq!(at_cut1, vec![vec!["p1", "100"], vec!["p2", "200"]]);

    let at_cut2_vt1500 = server
        .query_rows(&format!(
            "MATCH (a)-[r:BUYS]->(b) IN 'bt_orders' \
             AS OF SYSTEM TIME {cut2} AS OF VALID TIME 1500 \
             RETURN id(r), r.price ORDER BY id(r)"
        ))
        .await
        .unwrap();
    assert_eq!(at_cut2_vt1500, vec![vec!["p1", "150"]]);

    let at_cut2_vt2500 = server
        .query_rows(&format!(
            "MATCH (a)-[r:BUYS]->(b) IN 'bt_orders' \
             AS OF SYSTEM TIME {cut2} AS OF VALID TIME 2500 \
             RETURN id(r), r.price ORDER BY id(r)"
        ))
        .await
        .unwrap();
    assert_eq!(at_cut2_vt2500, vec![vec!["p1", "150"], vec!["p2", "200"]]);

    let current = server
        .query_rows("MATCH (a)-[r:BUYS]->(b) IN 'bt_orders' RETURN id(r), r.price ORDER BY id(r)")
        .await
        .unwrap();
    assert_eq!(current, vec![vec!["p2", "200"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_edges_algorithms_stats_and_wal_replay_across_restart() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION net").await.unwrap();

    // a -> b -> c costs 4.0 total; parallel edges a -> c cost 10.0 and 1.5 -> express wins.
    for sql in [
        "GRAPH INSERT EDGE IN 'net' FROM 'a' TO 'b' TYPE 'ROUTE' ID 'ab' WEIGHT 2.0",
        "GRAPH INSERT EDGE IN 'net' FROM 'b' TO 'c' TYPE 'ROUTE' ID 'bc' WEIGHT 2.0",
        "GRAPH INSERT EDGE IN 'net' FROM 'a' TO 'c' TYPE 'ROUTE' ID 'slow' WEIGHT 10.0 PROPERTIES { tier: 'economy' }",
        "GRAPH INSERT EDGE IN 'net' FROM 'a' TO 'c' TYPE 'ROUTE' ID 'fast' WEIGHT 1.5 PROPERTIES { tier: 'express' }",
        "GRAPH INSERT EDGE IN 'net' FROM 'a' TO 'c' TYPE 'ROUTE' ID 'mid' WEIGHT 8.0 PROPERTIES { tier: 'standard' }",
    ] {
        server.exec(sql).await.unwrap();
    }

    // Shortest path & SSSP select minimum-weight parallel edge a -> c (distance 1.5).
    let path_blob = server
        .query_text("GRAPH PATH IN 'net' FROM 'a' TO 'c' MAX_DEPTH 5 LABEL 'ROUTE'")
        .await
        .unwrap()
        .join("");
    let path: Vec<String> = serde_json::from_str(&path_blob).expect("path json");
    assert_eq!(path, vec!["a", "c"]);

    let sssp: HashMap<String, f64> = server
        .query_rows("GRAPH ALGO SSSP ON net SOURCE 'a'")
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r[0].clone(), r[1].parse::<f64>().expect("sssp distance")))
        .collect();
    assert!(
        (sssp["c"] - 1.5).abs() < 1e-6,
        "SSSP must select min-weight parallel edge (1.5): {sssp:?}"
    );

    // Degree sums parallel edge multiplicity: node a has out-degree 4 (ab + 3 parallel a->c),
    // node c has in-degree 4 (bc + 3 parallel a->c), node b has out=1, in=1 (total 2).
    let deg: HashMap<String, f64> = server
        .query_rows("GRAPH ALGO DEGREE ON net DIRECTION out")
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r[0].clone(), r[1].parse::<f64>().expect("degree")))
        .collect();
    // 3 nodes => normalizer = n - 1 = 2. a out=4 -> 2.0, b out=1 -> 0.5, c out=0 -> 0.0.
    assert!((deg["a"] - 2.0).abs() < 1e-6, "deg={deg:?}");
    assert!((deg["b"] - 0.5).abs() < 1e-6, "deg={deg:?}");

    // PageRank reflects parallel multiplicity: c receives 3 edges from a + 1 from b, vs b receives 1.
    let pr: HashMap<String, f64> = server
        .query_rows("GRAPH ALGO PAGERANK ON net ITERATIONS 20 TOLERANCE 1e-7")
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r[0].clone(), r[1].parse::<f64>().expect("rank")))
        .collect();
    assert!(
        pr["c"] > pr["b"],
        "parallel multiplicity flows rank to c: {pr:?}"
    );

    // SHOW GRAPH STATS counts all 5 parallel edges over 3 unique nodes.
    let stats = server.query_rows("SHOW GRAPH STATS 'net'").await.unwrap();
    let (nodes, edges, labels, _) = stats_row(&stats, "net");
    assert_eq!((nodes, edges, labels), (3, 5, 1));
    let verbose = server
        .query_rows("SHOW GRAPH STATS 'net' VERBOSE")
        .await
        .unwrap();
    assert_eq!(verbose[0], vec!["net", "ROUTE", "5"]);

    // WAL replay across full server restart preserves parallel edges, IDs, properties, and weights.
    let (server, _dir) = restart(server).await;

    let after_match = server
        .query_rows(
            "MATCH (a)-[r:ROUTE]->(c) IN 'net' WHERE a = 'a' AND c = 'c' \
             RETURN id(r), r.tier ORDER BY id(r)",
        )
        .await
        .unwrap();
    assert_eq!(
        after_match,
        vec![
            vec!["fast", "express"],
            vec!["mid", "standard"],
            vec!["slow", "economy"],
        ]
    );
    let after_stats = server.query_rows("SHOW GRAPH STATS 'net'").await.unwrap();
    assert_eq!(stats_row(&after_stats, "net").1, 5);
    let after_path_blob = server
        .query_text("GRAPH PATH IN 'net' FROM 'a' TO 'c' MAX_DEPTH 5 LABEL 'ROUTE'")
        .await
        .unwrap()
        .join("");
    let after_path: Vec<String> = serde_json::from_str(&after_path_blob).expect("path json");
    assert_eq!(after_path, vec!["a", "c"]);
}
