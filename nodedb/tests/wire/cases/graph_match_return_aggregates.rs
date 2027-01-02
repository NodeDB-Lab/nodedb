// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for `MATCH ... RETURN` aggregates (`count`, `sum`, `min`, `max`,
//! `avg`, `DISTINCT`) with implicit grouping across 1-core and 2-core servers,
//! pgwire, HTTP `/v1/query`, and Native `OpCode::GraphMatch`.

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::protocol::{OpCode, ResponseStatus, TextFields};

use crate::harness::TestServer;

async fn seed_aggregate_graph(server: &TestServer, coll: &str) {
    server
        .exec(&format!("CREATE COLLECTION {coll}"))
        .await
        .expect("create collection");
    for (id, risk) in [
        ("a1", 0.9),
        ("a2", 0.8),
        ("m1", 0.2),
        ("m2", 0.3),
        ("b1", 0.85),
        ("b2", 0.95),
    ] {
        server
            .exec(&format!(
                "INSERT INTO {coll} {{ id: '{id}', risk_score: {risk} }}"
            ))
            .await
            .expect("insert node doc");
    }
    // Two distinct 2-hop paths from a1 -> b1 via anonymous middle nodes m1, m2;
    // one 2-hop path from a2 -> b2 via m1.
    for (src, dst, label, id, props) in [
        ("a1", "m1", "transfers_to", "t1", Some(r#"{"w": 10}"#)),
        ("a1", "m2", "transfers_to", "t2", Some(r#"{"w": 10}"#)),
        ("m1", "b1", "transfers_to", "t3", Some(r#"{"w": 20}"#)),
        ("m2", "b1", "transfers_to", "t4", None),
        ("a2", "m1", "transfers_to", "t5", Some(r#"{"w": 5}"#)),
        ("m1", "b2", "transfers_to", "t6", Some(r#"{"w": 15}"#)),
        // Three parallel edges of the same label between p -> q with distinct edge_ids.
        ("p", "q", "buys", "e1", Some(r#"{"w": 4}"#)),
        ("p", "q", "buys", "e2", Some(r#"{"w": 4}"#)),
        ("p", "q", "buys", "e3", Some(r#"{"w": 10}"#)),
        ("p", "q", "buys", "e4", None),
    ] {
        let mut sql = format!(
            "GRAPH INSERT EDGE IN '{coll}' FROM '{src}' TO '{dst}' TYPE '{label}' ID '{id}'"
        );
        if let Some(p) = props {
            sql.push_str(&format!(" PROPERTIES '{p}'"));
        }
        server.exec(&sql).await.expect("insert edge");
    }
}

async fn assert_aggregates_on_server(server: &TestServer, coll: &str) {
    seed_aggregate_graph(server, coll).await;

    // 1. Anonymous middle node: count(*) counts distinct matches, not distinct (a, b).
    let anon = server
        .query_text_joined(&format!(
            "MATCH (a)-[]->()-[]->(b) IN '{coll}' \
             RETURN a, b, count(*) AS paths ORDER BY paths DESC, a ASC, b ASC"
        ))
        .await
        .expect("anonymous middle node count");
    assert_eq!(
        anon,
        vec!["a1\tb1\t2", "a1\tb2\t1", "a2\tb1\t1", "a2\tb2\t1"]
    );

    // 2. Node property filter + ORDER BY aggregate alias DESC + LIMIT.
    let top = server
        .query_text_joined(&format!(
            "MATCH (a)-[:transfers_to]->()-[:transfers_to]->(b) IN '{coll}' \
             WHERE a.risk_score > 0.7 AND b.risk_score > 0.7 \
             RETURN a.id, b.id, count(*) AS paths ORDER BY paths DESC, a.id ASC, b.id ASC LIMIT 2"
        ))
        .await
        .expect("ordered limited paths");
    assert_eq!(top, vec!["a1\tb1\t2", "a1\tb2\t1"]);

    // 3. Parallel edges with NULL property in count/sum/avg/min/max and count(DISTINCT).
    let par_sql = format!(
        "MATCH (a)-[r:buys]->(b) IN '{coll}' \
         RETURN a, b, count(*) AS total, count(r.w) AS non_null, \
         count(DISTINCT r.w) AS dist_w, sum(r.w) AS s, min(r.w) AS mi, max(r.w) AS ma, avg(r.w) AS av"
    );
    let par = server
        .query_named_rows(&par_sql)
        .await
        .expect("parallel edge aggregates");
    assert_eq!(par.len(), 1);
    assert_eq!(par[0]["a"], "p");
    assert_eq!(par[0]["b"], "q");
    assert_eq!(par[0]["total"], "4");
    assert_eq!(par[0]["non_null"], "3");
    assert_eq!(par[0]["dist_w"], "2");
    assert_eq!(par[0]["s"], "18");
    assert_eq!(par[0]["mi"], "4");
    assert_eq!(par[0]["ma"], "10");
    let avg_num: f64 = par[0]["av"].parse().expect("numeric avg");
    assert!((avg_num - 6.0).abs() < 1e-9, "avg={avg_num}");

    // 4. Unnamed parallel edges still count every edge_id.
    let unnamed_par = server
        .query_text(&format!(
            "MATCH (a)-[:buys]->(b) IN '{coll}' RETURN count(*) AS c"
        ))
        .await
        .expect("unnamed parallel edge count");
    assert_eq!(unnamed_par, vec!["4"]);

    // 5. 0 matches without group key -> 1 row (count=0, sum/min/max/avg=NULL).
    let zero_ungrouped = server
        .query_named_rows(&format!(
            "MATCH (a)-[r:buys]->(b) IN '{coll}' WHERE r.w > 999 \
             RETURN count(*) AS c, sum(r.w) AS s, min(r.w) AS mi, max(r.w) AS ma, avg(r.w) AS av"
        ))
        .await
        .expect("zero matches ungrouped");
    assert_eq!(zero_ungrouped.len(), 1);
    assert_eq!(zero_ungrouped[0]["c"], "0");
    assert_eq!(zero_ungrouped[0]["s"], "");
    assert_eq!(zero_ungrouped[0]["mi"], "");
    assert_eq!(zero_ungrouped[0]["ma"], "");
    assert_eq!(zero_ungrouped[0]["av"], "");

    // 6. 0 matches with group key -> 0 rows.
    let zero_grouped = server
        .query_rows(&format!(
            "MATCH (a)-[r:buys]->(b) IN '{coll}' WHERE r.w > 999 RETURN a, count(*) AS c"
        ))
        .await
        .expect("zero matches grouped");
    assert!(zero_grouped.is_empty(), "grouped 0 matches must be empty");

    // 7. Unsupported function in RETURN is refused with SQLSTATE 0A000.
    let err = server
        .client
        .simple_query(&format!(
            "MATCH (a)-[:buys]->(b) IN '{coll}' RETURN collect(b)"
        ))
        .await
        .expect_err("collect() must be refused");
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("0A000"),
        "unsupported function must return 0A000: {err}"
    );

    // 8. Surface parity across pgwire, HTTP /v1/query, and Native OpCode::GraphMatch.
    let parity_sql = format!(
        "MATCH (a)-[r:buys]->(b) IN '{coll}' \
         RETURN a, count(*) AS c, sum(r.w) AS s ORDER BY c DESC LIMIT 1"
    );
    let pg_rows = server
        .query_named_rows(&parity_sql)
        .await
        .expect("pgwire parity");
    assert_eq!(pg_rows.len(), 1);
    assert_eq!(pg_rows[0]["a"], "p");
    assert_eq!(pg_rows[0]["c"], "4");
    assert_eq!(pg_rows[0]["s"], "18");

    let (http_status, http_body) = server.http_query(&parity_sql).await;
    assert_eq!(http_status, 200, "HTTP body: {http_body}");
    let http_json: serde_json::Value = serde_json::from_str(&http_body).expect("HTTP JSON");
    let http_rows = http_json["rows"].as_array().expect("HTTP rows");
    assert_eq!(http_rows.len(), 1);
    assert_eq!(http_rows[0]["a"], "p");
    assert_eq!(http_rows[0]["c"], 4);
    assert_eq!(http_rows[0]["s"], 18);

    let mut native = open_trust_session(server.native_port, "nodedb").await;
    let native_resp = send_request(
        &mut native,
        1,
        OpCode::GraphMatch,
        TextFields {
            match_query: Some(parity_sql),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        native_resp.status,
        ResponseStatus::Ok,
        "native GraphMatch failed: {native_resp:?}"
    );
    let native_cols = native_resp.columns.expect("native columns");
    let native_rows = native_resp.rows.expect("native rows");
    assert_eq!(native_rows.len(), 1);
    let col_idx = |name: &str| {
        native_cols
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("missing column {name} in {native_cols:?}"))
    };
    assert_eq!(
        native_rows[0][col_idx("a")],
        nodedb_types::Value::String("p".into())
    );
    assert_eq!(
        native_rows[0][col_idx("c")],
        nodedb_types::Value::Integer(4)
    );
    assert_eq!(
        native_rows[0][col_idx("s")],
        nodedb_types::Value::Integer(18)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn match_return_aggregates_single_core() {
    let server = TestServer::start_multicores(1).await;
    assert_aggregates_on_server(&server, "g_agg_1c").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn match_return_aggregates_two_cores() {
    let server = TestServer::start_multicores(2).await;
    assert_aggregates_on_server(&server, "g_agg_2c").await;
}
