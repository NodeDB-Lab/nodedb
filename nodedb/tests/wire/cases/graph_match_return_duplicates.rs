// SPDX-License-Identifier: BUSL-1.1

//! `MATCH ... RETURN` keeps one row per distinct pattern match, even when two
//! matches project to identical output rows or differ only on anonymous pattern
//! elements. `RETURN DISTINCT` collapses equal visible rows.

use crate::harness::TestServer;

async fn seed_diamond_chain(server: &TestServer, coll: &str) {
    server
        .exec(&format!("CREATE COLLECTION {coll}"))
        .await
        .unwrap();
    for node in ["a", "b", "c", "d", "e", "f"] {
        server
            .exec(&format!("INSERT INTO {coll} {{ id: '{node}', n: 1 }}"))
            .await
            .unwrap();
    }
    for (src, dst) in [
        ("a", "b"),
        ("a", "c"),
        ("b", "d"),
        ("c", "d"),
        ("d", "e"),
        ("e", "f"),
    ] {
        server
            .exec(&format!(
                "GRAPH INSERT EDGE IN '{coll}' FROM '{src}' TO '{dst}' TYPE 'knows'"
            ))
            .await
            .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn match_return_keeps_duplicate_projected_rows_across_pgwire_and_http() {
    let server = TestServer::start_multicores(1).await;
    seed_diamond_chain(&server, "g_dup").await;

    let both = server
        .query_rows("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN a.id, b.id")
        .await
        .unwrap();
    assert_eq!(
        both.len(),
        6,
        "control: six edges give six (a.id, b.id) rows"
    );

    let mut b_ids: Vec<String> = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN b.id")
        .await
        .unwrap();
    b_ids.sort();
    assert_eq!(b_ids, vec!["b", "c", "d", "d", "e", "f"]);

    let mut a_ids: Vec<String> = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN a.id")
        .await
        .unwrap();
    a_ids.sort();
    assert_eq!(a_ids, vec!["a", "a", "b", "c", "d", "e"]);

    let mut b_nodes: Vec<String> = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN b")
        .await
        .unwrap();
    b_nodes.sort();
    assert_eq!(b_nodes, vec!["b", "c", "d", "d", "e", "f"]);

    let same_props = server
        .query_rows("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN a.n, b.n")
        .await
        .unwrap();
    assert_eq!(
        same_props,
        vec![vec!["1".to_string(), "1".to_string()]; 6],
        "six matches with identical projected properties stay six rows"
    );

    let mut distinct_b: Vec<String> = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN DISTINCT b.id")
        .await
        .unwrap();
    distinct_b.sort();
    assert_eq!(distinct_b, vec!["b", "c", "d", "e", "f"]);

    let ordered_limit = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN b ORDER BY b LIMIT 4")
        .await
        .unwrap();
    assert_eq!(ordered_limit, vec!["b", "c", "d", "d"]);

    let ordered_offset = server
        .query_text("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN b ORDER BY b LIMIT 2 OFFSET 2")
        .await
        .unwrap();
    assert_eq!(ordered_offset, vec!["d", "d"]);

    // HTTP /v1/query parity and no leaked hidden keys.
    let (status, body) = server
        .http_query("MATCH (a)-[:knows]->(b) IN 'g_dup' RETURN b.id")
        .await;
    assert_eq!(status, 200, "HTTP body: {body}");
    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
    let http_rows = parsed["rows"].as_array().expect("rows array");
    assert_eq!(http_rows.len(), 6, "HTTP rows: {body}");
    for row in http_rows {
        let obj = row.as_object().expect("row object");
        assert_eq!(obj.len(), 1, "no hidden keys leaked in HTTP row: {obj:?}");
        assert!(obj.contains_key("b.id"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn match_keeps_anonymous_node_untyped_edge_optional_and_overlay_duplicates() {
    let server = TestServer::start_multicores(1).await;
    seed_diamond_chain(&server, "g_anon").await;

    let mut anon_b: Vec<String> = server
        .query_text("MATCH ()-[:knows]->(b) IN 'g_anon' RETURN b")
        .await
        .unwrap();
    anon_b.sort();
    assert_eq!(anon_b, vec!["b", "c", "d", "d", "e", "f"]);

    let mut anon_unprojected: Vec<String> = server
        .query_text("MATCH ()-[:knows]->(b) IN 'g_anon'")
        .await
        .unwrap();
    anon_unprojected.sort();
    assert_eq!(anon_unprojected, vec!["b", "c", "d", "d", "e", "f"]);

    let mut anon_distinct: Vec<String> = server
        .query_text("MATCH ()-[:knows]->(b) IN 'g_anon' RETURN DISTINCT b")
        .await
        .unwrap();
    anon_distinct.sort();
    assert_eq!(anon_distinct, vec!["b", "c", "d", "e", "f"]);

    // Multi-label untyped edge: two distinct labels between the same endpoints.
    server.exec("CREATE COLLECTION g_multi").await.unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'g_multi' FROM 'x' TO 'y' TYPE 'knows'")
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'g_multi' FROM 'x' TO 'y' TYPE 'likes'")
        .await
        .unwrap();
    let multi = server
        .query_rows("MATCH (a)-[]->(b) IN 'g_multi' RETURN a, b")
        .await
        .unwrap();
    assert_eq!(multi.len(), 2, "two distinct edge labels stay two rows");
    let multi_distinct = server
        .query_rows("MATCH (a)-[]->(b) IN 'g_multi' RETURN DISTINCT a, b")
        .await
        .unwrap();
    assert_eq!(multi_distinct.len(), 1);

    // OPTIONAL MATCH with two unmatched edges projects two NULL rows.
    let opt = server
        .query_rows(
            "MATCH (a)-[:knows]->(b) OPTIONAL MATCH (b)-[:missing]->(c) IN 'g_multi' RETURN c",
        )
        .await
        .unwrap();
    assert_eq!(opt.len(), 1);
    server
        .exec("GRAPH INSERT EDGE IN 'g_multi' FROM 'z' TO 'w' TYPE 'knows'")
        .await
        .unwrap();
    let opt_two = server
        .query_rows(
            "MATCH (a)-[:knows]->(b) OPTIONAL MATCH (b)-[:missing]->(c) IN 'g_multi' RETURN c",
        )
        .await
        .unwrap();
    assert_eq!(
        opt_two.len(),
        2,
        "two unmatched OPTIONAL MATCH rows stay two NULL rows: {opt_two:?}"
    );

    // Transaction overlay path: two staged edges into one node project the
    // same destination twice.
    server.exec("CREATE COLLECTION g_ov").await.unwrap();
    server.exec("BEGIN").await.unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'g_ov' FROM 's1' TO 't' TYPE 'loop'")
        .await
        .unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'g_ov' FROM 's2' TO 't' TYPE 'loop'")
        .await
        .unwrap();
    let in_tx = server
        .query_text("MATCH (a)-[:loop]->(b) IN 'g_ov' RETURN b")
        .await
        .unwrap();
    assert_eq!(in_tx, vec!["t", "t"]);
    server.exec("ROLLBACK").await.unwrap();
}
