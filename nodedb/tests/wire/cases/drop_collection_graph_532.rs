// SPDX-License-Identifier: BUSL-1.1

//! End-to-end pgwire and restart regression tests for issue #532:
//! `DROP COLLECTION` and `DROP COLLECTION ... PURGE` must leave zero stale
//! graph edges or deleted-node tombstones in `EdgeStore` or any core's
//! in-memory `CsrIndex`, both before and across server restarts.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::{TestDataDir, TestServer};

async fn affected(server: &TestServer, sql: &str) -> u64 {
    let msgs = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    for msg in msgs {
        if let SimpleQueryMessage::CommandComplete(n) = msg {
            return n;
        }
    }
    panic!("missing CommandComplete tag for: {sql}");
}

async fn traverse_edges(
    server: &TestServer,
    collection: &str,
    from: &str,
    direction: &str,
) -> Vec<serde_json::Value> {
    let sql =
        format!("GRAPH TRAVERSE IN '{collection}' FROM '{from}' DEPTH 1 DIRECTION {direction}");
    let rows = server
        .query_text(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let [text] = rows.as_slice() else {
        panic!("{sql}: expected one result row, got {rows:?}");
    };
    let parsed: serde_json::Value =
        serde_json::from_str(text).unwrap_or_else(|e| panic!("{sql}: invalid json {text}: {e}"));
    parsed["edges"]
        .as_array()
        .unwrap_or_else(|| panic!("{sql}: missing edges array in {parsed}"))
        .clone()
}

async fn assert_collection_graph_empty(server: &TestServer, collection: &str) {
    let out_edges = traverse_edges(server, collection, "a", "out").await;
    assert!(
        out_edges.is_empty(),
        "stale outbound GRAPH TRAVERSE edges in '{collection}': {out_edges:?}"
    );
    let in_edges = traverse_edges(server, collection, "b", "in").await;
    assert!(
        in_edges.is_empty(),
        "stale inbound GRAPH TRAVERSE edges in '{collection}': {in_edges:?}"
    );

    let match_rows = server
        .query_rows(&format!(
            "MATCH (a)-[r]->(b) IN '{collection}' RETURN a, id(r), r, b"
        ))
        .await
        .expect("MATCH query");
    assert!(
        match_rows.is_empty(),
        "stale MATCH rows in '{collection}': {match_rows:?}"
    );

    let stats_rows = server
        .query_rows(&format!("SHOW GRAPH STATS '{collection}'"))
        .await
        .expect("SHOW GRAPH STATS");
    assert!(
        stats_rows.is_empty()
            || stats_rows
                .iter()
                .filter(|r| r[0] == collection)
                .all(|r| r[1] == "0" && r[2] == "0" && r[3] == "0"),
        "expected 0 graph stats for '{collection}', got {stats_rows:?}"
    );

    let pr_rows = server
        .query_rows(&format!("GRAPH ALGO PAGERANK ON {collection}"))
        .await
        .expect("GRAPH ALGO PAGERANK");
    assert!(
        pr_rows.is_empty(),
        "expected empty PageRank on recreated '{collection}', got {pr_rows:?}"
    );
}

async fn assert_other_intact(server: &TestServer) {
    let trav = traverse_edges(server, "other", "a", "out").await;
    assert_eq!(trav.len(), 2, "expected both edges in 'other': {trav:?}");

    let rows = server
        .query_rows(
            "MATCH (a)-[r:k]->(b) IN 'other' RETURN id(r), r.owner, r.parallel ORDER BY id(r)",
        )
        .await
        .expect("match other");
    assert_eq!(
        rows,
        vec![vec!["", "other", ""], vec!["e1", "other", "p1"],]
    );

    let stats = server
        .query_rows("SHOW GRAPH STATS 'other'")
        .await
        .expect("stats other");
    let row = stats
        .iter()
        .find(|r| r[0] == "other")
        .unwrap_or_else(|| panic!("missing stats row for 'other': {stats:?}"));
    assert_eq!(row[1], "2", "node_count for 'other'");
    assert_eq!(row[2], "2", "edge_count for 'other'");

    let pr = server
        .query_rows("GRAPH ALGO PAGERANK ON other")
        .await
        .expect("pagerank other");
    assert_eq!(pr.len(), 2, "expected 2 nodes in 'other' PageRank: {pr:?}");
}

async fn reopen_multicores(
    server: TestServer,
    dir: TestDataDir,
    cores: usize,
) -> (TestServer, TestDataDir) {
    server.graceful_shutdown().await;
    TestServer::open_on_path_multicores(dir, cores).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_then_recreate_clears_graph_edges() {
    let server = TestServer::start_multicores(2).await;
    server.exec("CREATE COLLECTION g").await.expect("create g");
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' PROPERTIES '{}'"
        )
        .await,
        1
    );
    assert_eq!(traverse_edges(&server, "g", "a", "out").await.len(), 1);

    server.exec("DROP COLLECTION g").await.expect("drop g");
    server
        .exec("CREATE COLLECTION g")
        .await
        .expect("recreate g");

    assert_collection_graph_empty(&server, "g").await;
    assert_eq!(
        affected(&server, "GRAPH DELETE EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k'").await,
        0,
        "deleting a removed edge after recreate must report 0 affected"
    );

    // Fresh inserts into the recreated collection remain isolated from the dropped edge.
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'x' TO 'y' TYPE 'k' PROPERTIES { tag: 'new' }"
        )
        .await,
        1
    );
    let fresh_match = server
        .query_rows("MATCH (a)-[r:k]->(b) IN 'g' RETURN a, b, r.tag")
        .await
        .expect("fresh match");
    assert_eq!(fresh_match, vec![vec!["x", "y", "new"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_purge_then_recreate_clears_graph_edges() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION g").await.expect("create g");
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' PROPERTIES '{}'"
        )
        .await,
        1
    );

    server
        .exec("DROP COLLECTION g PURGE")
        .await
        .expect("drop purge g");
    server
        .exec("CREATE COLLECTION g")
        .await
        .expect("recreate g");

    assert_collection_graph_empty(&server, "g").await;
    // Unscoped MATCH must not leak purged edges either.
    let unscoped = server
        .query_rows("MATCH (a)-[r:k]->(b) WHERE a = 'a' AND b = 'b' RETURN a, b")
        .await
        .expect("unscoped match");
    assert!(
        unscoped.is_empty(),
        "purged edge leaked in unscoped MATCH: {unscoped:?}"
    );

    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'x' TO 'y' TYPE 'k' PROPERTIES { tag: 'fresh' }"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_and_purge_clear_parallel_edges() {
    let server = TestServer::start_multicores(2).await;
    for (coll, use_purge) in [("g_par_soft", false), ("g_par_purge", true)] {
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("create");
        for sql in [
            format!(
                "GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' ID 'e1' WEIGHT 2.0 PROPERTIES {{ tag: 'one' }}"
            ),
            format!(
                "GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' ID 'e2' WEIGHT 5.0 PROPERTIES {{ tag: 'two' }}"
            ),
            format!("GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' PROPERTIES '{{}}'"),
        ] {
            assert_eq!(affected(&server, &sql).await, 1);
        }

        let before = server
            .query_rows(&format!(
                "MATCH (a)-[r:k]->(b) IN '{coll}' RETURN id(r) ORDER BY id(r)"
            ))
            .await
            .expect("before match");
        assert_eq!(before.len(), 3, "{before:?}");

        let drop_sql = if use_purge {
            format!("DROP COLLECTION {coll} PURGE")
        } else {
            format!("DROP COLLECTION {coll}")
        };
        server.exec(&drop_sql).await.expect("drop");
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("recreate");

        assert_collection_graph_empty(&server, coll).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_after_plain_drop_then_recreate_clears_graph_edges() {
    let server = TestServer::start_multicores(2).await;
    server.exec("CREATE COLLECTION g").await.expect("create g");
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' PROPERTIES '{}'"
        )
        .await,
        1
    );
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' ID 'e1' WEIGHT 3.0 PROPERTIES { tag: 'p1' }"
        )
        .await,
        1
    );
    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' ID 'e2' WEIGHT 4.0 PROPERTIES { tag: 'p2' }"
        )
        .await,
        1
    );

    // Soft-drop before Restart 1; CSR rebuild on Restart 1 reloads the soft-dropped edges.
    server.exec("DROP COLLECTION g").await.expect("soft drop");

    let (server, dir) = server.take_dir();
    let (server, dir) = reopen_multicores(server, dir, 2).await;

    // Recreate after Restart 1: old edges must be purged from both EdgeStore and every core's CSR.
    server.exec("CREATE COLLECTION g").await.expect("recreate");
    assert_collection_graph_empty(&server, "g").await;

    assert_eq!(
        affected(
            &server,
            "GRAPH INSERT EDGE IN 'g' FROM 'c' TO 'd' TYPE 'k' PROPERTIES { gen: 2 }"
        )
        .await,
        1
    );

    let (server, _dir2) = reopen_multicores(server, dir, 2).await;
    assert!(
        traverse_edges(&server, "g", "a", "out").await.is_empty(),
        "stale edge must stay absent after restart 2"
    );
    let kept = server
        .query_rows("MATCH (x)-[r:k]->(y) IN 'g' RETURN x, y, r.gen")
        .await
        .expect("kept match");
    assert_eq!(kept, vec![vec!["c", "d", "2"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_after_drop_purge_then_recreate_clears_graph_edges() {
    let server = TestServer::start_multicores(2).await;
    for coll in ["g_before", "g_after"] {
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("create");
        assert_eq!(
            affected(
                &server,
                &format!(
                    "GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' ID 'e1' PROPERTIES '{{}}'"
                )
            )
            .await,
            1
        );
        server
            .exec(&format!("DROP COLLECTION {coll} PURGE"))
            .await
            .expect("drop purge");
    }

    // Recreate `g_before` prior to restart and confirm empty immediately.
    server
        .exec("CREATE COLLECTION g_before")
        .await
        .expect("recreate g_before");
    assert_collection_graph_empty(&server, "g_before").await;

    let (server, dir) = server.take_dir();
    let (server, _dir) = reopen_multicores(server, dir, 2).await;

    assert_collection_graph_empty(&server, "g_before").await;
    // Recreate `g_after` after restart and confirm empty.
    server
        .exec("CREATE COLLECTION g_after")
        .await
        .expect("recreate g_after");
    assert_collection_graph_empty(&server, "g_after").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_and_purge_keep_other_collection_with_same_triple_intact() {
    let server = TestServer::start_multicores(2).await;
    for coll in ["g", "other"] {
        server
            .exec(&format!("CREATE COLLECTION {coll}"))
            .await
            .expect("create");
        assert_eq!(
            affected(
                &server,
                &format!(
                    "GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' PROPERTIES {{ owner: '{coll}' }}"
                )
            )
            .await,
            1
        );
        assert_eq!(
            affected(
                &server,
                &format!(
                    "GRAPH INSERT EDGE IN '{coll}' FROM 'a' TO 'b' TYPE 'k' ID 'e1' WEIGHT 2.5 PROPERTIES {{ parallel: 'p1', owner: '{coll}' }}"
                )
            )
            .await,
            1
        );
    }

    // First test DROP ... PURGE on `g`, then recreate + reinsert + plain DROP + recreate.
    server
        .exec("DROP COLLECTION g PURGE")
        .await
        .expect("purge g");
    server
        .exec("CREATE COLLECTION g")
        .await
        .expect("recreate g");
    assert_collection_graph_empty(&server, "g").await;
    assert_other_intact(&server).await;

    // Plain soft-drop on `g`, restart, recreate `g`: `other` still keeps all edges and properties.
    server
        .exec("GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'k' PROPERTIES '{}'")
        .await
        .expect("reinsert g");
    server.exec("DROP COLLECTION g").await.expect("soft drop g");
    let (server, dir) = server.take_dir();
    let (server, _dir) = reopen_multicores(server, dir, 2).await;
    server
        .exec("CREATE COLLECTION g")
        .await
        .expect("recreate g after restart");
    assert_collection_graph_empty(&server, "g").await;
    assert_other_intact(&server).await;
}
