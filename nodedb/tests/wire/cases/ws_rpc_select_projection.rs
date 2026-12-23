// SPDX-License-Identifier: BUSL-1.1

//! A WebSocket RPC `/v1/ws` SQL statement answers the rows HTTP `/v1/query`
//! answers: the SELECT list with its aliases and computed columns, KV point
//! rows, search hits under their primary key, and masked columns.
//!
//! The RPC `result` is the HTTP `rows` array: empty for no row, one element for
//! one row.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Message, http};

use crate::harness::TestServer;

/// The `result` of one `/v1/ws` query, under `token` when the caller has one.
async fn ws_result(server: &TestServer, token: Option<&str>, sql: &str) -> Value {
    let mut request = format!("ws://127.0.0.1:{}/v1/ws", server.http_port)
        .into_client_request()
        .expect("WS request");
    if let Some(token) = token {
        request.headers_mut().insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).expect("auth header"),
        );
    }
    let (mut ws, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("connect /v1/ws");
    let frame = json!({ "id": 1, "method": "query", "params": { "sql": sql } });
    ws.send(Message::Text(frame.to_string().into()))
        .await
        .expect("send /v1/ws query");
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(30), ws.next())
            .await
            .expect("timeout waiting for /v1/ws answer")
            .expect("ws stream open")
            .expect("ws frame");
        let Message::Text(text) = msg else {
            continue;
        };
        let answer: Value =
            serde_json::from_str(&text).unwrap_or_else(|e| panic!("invalid JSON {text}: {e}"));
        if answer["id"] != 1 {
            continue;
        }
        assert!(answer.get("error").is_none(), "{sql}: {answer}");
        return answer["result"].clone();
    }
}

/// The `rows` of one `/v1/query` request.
async fn http_rows(server: &TestServer, token: Option<&str>, sql: &str) -> Vec<Value> {
    let mut request = reqwest::Client::new()
        .post(format!("http://127.0.0.1:{}/v1/query", server.http_port))
        .json(&json!({ "sql": sql }));
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request.send().await.expect("POST /v1/query");
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert!(status.is_success(), "{sql}: {status} {body}");
    let body: Value =
        serde_json::from_str(&body).unwrap_or_else(|e| panic!("invalid JSON {body}: {e}"));
    body["rows"]
        .as_array()
        .unwrap_or_else(|| panic!("{sql}: no `rows` array in {body}"))
        .clone()
}

/// Assert that both routes answer `sql` with exactly `expected`.
async fn assert_both(server: &TestServer, token: Option<&str>, sql: &str, expected: Vec<Value>) {
    let over_http = http_rows(server, token, sql).await;
    assert_eq!(over_http, expected, "HTTP rows of {sql}");
    let over_ws = ws_result(server, token, sql).await;
    assert_eq!(over_ws, Value::Array(expected), "WS result of {sql}");
}

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_rows_of_a_select_list_match_http_on_every_engine() {
    let server = TestServer::start().await;
    for (name, create) in [
        (
            "ws_strict",
            "CREATE COLLECTION ws_strict (id TEXT PRIMARY KEY, name TEXT, score INT) \
             WITH (engine='document_strict')",
        ),
        (
            "ws_schemaless",
            "CREATE COLLECTION ws_schemaless WITH (engine='document_schemaless')",
        ),
        (
            "ws_columnar",
            "CREATE COLLECTION ws_columnar COLUMNS (id TEXT, name TEXT, score INT) \
             WITH (engine='columnar')",
        ),
        (
            "ws_kv",
            "CREATE COLLECTION ws_kv (id TEXT PRIMARY KEY, name TEXT, score INT) \
             WITH (engine='kv')",
        ),
    ] {
        exec(&server, create).await;
        exec(
            &server,
            &format!(
                "INSERT INTO {name} (id, name, score) VALUES ('a', 'alpha', 10), ('b', 'beta', 20)"
            ),
        )
        .await;

        assert_both(
            &server,
            None,
            &format!("SELECT id, name AS who, score + 5 AS adjusted FROM {name} ORDER BY id"),
            vec![
                json!({ "id": "a", "who": "alpha", "adjusted": 15 }),
                json!({ "id": "b", "who": "beta", "adjusted": 25 }),
            ],
        )
        .await;
        assert_both(
            &server,
            None,
            &format!("SELECT name FROM {name} WHERE score = 20"),
            vec![json!({ "name": "beta" })],
        )
        .await;
        assert_both(
            &server,
            None,
            &format!("SELECT name FROM {name} WHERE score = 99"),
            Vec::new(),
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_rows_of_a_kv_point_get_match_http() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION ws_point (id TEXT PRIMARY KEY, name TEXT, score INT) \
         WITH (engine='kv')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO ws_point (id, name, score) VALUES ('a', 'alpha', 10)",
    )
    .await;

    assert_both(
        &server,
        None,
        "SELECT id, name AS who FROM ws_point WHERE id = 'a'",
        vec![json!({ "id": "a", "who": "alpha" })],
    )
    .await;
    assert_both(
        &server,
        None,
        "SELECT id, name AS who FROM ws_point WHERE id = 'zz'",
        Vec::new(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_search_hits_name_their_primary_key() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION ws_text WITH (engine='document_schemaless')",
    )
    .await;
    exec(&server, "CREATE SEARCH INDEX ON ws_text (body)").await;
    exec(
        &server,
        "INSERT INTO ws_text { id: 'a', body: 'rust lang', title: 'Rust' }",
    )
    .await;
    exec(
        &server,
        "INSERT INTO ws_text { id: 'b', body: 'python lang', title: 'Python' }",
    )
    .await;
    assert_both(
        &server,
        None,
        "SELECT id, title AS heading FROM ws_text WHERE text_match(body, 'rust')",
        vec![json!({ "id": "a", "heading": "Rust" })],
    )
    .await;

    exec(
        &server,
        "CREATE COLLECTION ws_vector WITH (engine='document_schemaless')",
    )
    .await;
    exec(&server, "CREATE INDEX ON ws_vector (embedding)").await;
    exec(
        &server,
        "INSERT INTO ws_vector { id: 'v1', embedding: [1.0, 0.0, 0.0], label: 'cat' }",
    )
    .await;
    exec(
        &server,
        "INSERT INTO ws_vector { id: 'v2', embedding: [0.0, 1.0, 0.0], label: 'dog' }",
    )
    .await;
    assert_both(
        &server,
        None,
        "SELECT id, label AS kind FROM ws_vector \
         ORDER BY vector_distance(embedding, ARRAY[1.0, 0.0, 0.0]) LIMIT 2",
        vec![
            json!({ "id": "v1", "kind": "cat" }),
            json!({ "id": "v2", "kind": "dog" }),
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_rows_keep_a_redacted_column_masked() {
    let server = TestServer::start().await;
    let password = format!("ws-reader-{}-pw", std::process::id());
    server
        .create_user("ws_reader", &password, "readwrite")
        .await;
    for (name, engine) in [("ws_masked", "document_strict"), ("ws_masked_kv", "kv")] {
        exec(
            &server,
            &format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, code TEXT) \
                 WITH (engine='{engine}')"
            ),
        )
        .await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, code) VALUES ('a', 'stored-code')"),
        )
        .await;
        exec(
            &server,
            &format!(
                "CREATE REDACTION POLICY {name}_code ON {name} FOR ROLE readwrite (code MASK '***')"
            ),
        )
        .await;
    }
    let token = server
        .query_named_rows("CREATE API KEY FOR ws_reader")
        .await
        .expect("CREATE API KEY")
        .first()
        .and_then(|row| row.get("api_key"))
        .cloned()
        .expect("api_key row");

    for name in ["ws_masked", "ws_masked_kv"] {
        for (sql, expected) in [
            (
                format!("SELECT id, code FROM {name}"),
                json!({ "id": "a", "code": "***" }),
            ),
            (
                format!("SELECT code AS label FROM {name}"),
                json!({ "label": "***" }),
            ),
            (
                format!("SELECT code AS label FROM {name} WHERE id = 'a'"),
                json!({ "label": "***" }),
            ),
            (
                format!("SELECT * FROM {name}"),
                json!({ "id": "a", "code": "***" }),
            ),
        ] {
            assert_both(&server, Some(&token), &sql, vec![expected]).await;
        }
    }
}

/// One statement set per engine: `create`, `insert` of two rows, and the
/// predicate that reads the first row by the engine's own access path.
const ENGINES: [(&str, &str, &str, &str); 7] = [
    (
        "strict",
        "(id TEXT PRIMARY KEY, name TEXT, a INT) WITH (engine='document_strict')",
        "(id, name, a) VALUES ('1', 'ali', 2), ('2', 'abu', 3)",
        "id = '1'",
    ),
    (
        "schemaless",
        "WITH (engine='document_schemaless')",
        "(id, name, a) VALUES ('1', 'ali', 2), ('2', 'abu', 3)",
        "id = '1'",
    ),
    (
        "columnar",
        "(id TEXT PRIMARY KEY, name TEXT, a INT) WITH (engine='columnar')",
        "(id, name, a) VALUES ('1', 'ali', 2), ('2', 'abu', 3)",
        "id = '1'",
    ),
    (
        "kv",
        "(key TEXT PRIMARY KEY, name TEXT, a INT) WITH (engine='kv')",
        "(key, name, a) VALUES ('1', 'ali', 2), ('2', 'abu', 3)",
        "key = '1'",
    ),
    (
        "timeseries",
        "(ts TIMESTAMP TIME_KEY, name TEXT, a INT) WITH (engine='timeseries')",
        "(ts, name, a) VALUES ('2024-01-01T00:00:00Z', 'ali', 2), \
         ('2024-01-01T00:00:01Z', 'abu', 3)",
        "name = 'ali'",
    ),
    (
        "spatial",
        "(id TEXT PRIMARY KEY, name TEXT, a INT, loc GEOMETRY SPATIAL_INDEX) \
         WITH (engine='spatial')",
        "(id, name, a, loc) VALUES ('1', 'ali', 2, ST_Point(1, 1)), ('2', 'abu', 3, ST_Point(9, 9))",
        "ST_DWithin(loc, ST_Point(1, 1), 1000)",
    ),
    (
        "vector",
        "(id TEXT PRIMARY KEY, name TEXT, a INT, emb VECTOR(3)) WITH (engine='document_strict')",
        "(id, name, a, emb) VALUES ('1', 'ali', 2, ARRAY[1.0, 0.0, 0.0]), \
         ('2', 'abu', 3, ARRAY[0.0, 1.0, 0.0])",
        "id = '1'",
    ),
];

/// Every engine answers an array on both routes, by key, by scan, in a
/// `BEGIN; ...; COMMIT` request, from RETURNING and for a write count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_result_is_the_http_rows_array_on_every_engine() {
    let server = TestServer::start().await;
    let ali = json!({ "who": "ali", "n": 3 });
    let abu = json!({ "who": "abu", "n": 4 });
    for (tag, create, insert, first) in ENGINES {
        let name = format!("ws8_{tag}");
        exec(&server, &format!("CREATE COLLECTION {name} {create}")).await;
        exec(&server, &format!("INSERT INTO {name} {insert}")).await;
        let select = format!("SELECT name AS who, a + 1 AS n FROM {name}");
        for (sql, expected) in [
            (format!("{select} WHERE a = 99"), vec![]),
            (format!("{select} WHERE {first}"), vec![ali.clone()]),
            (
                format!("{select} ORDER BY a"),
                vec![ali.clone(), abu.clone()],
            ),
            (
                format!("BEGIN; {select} WHERE a = 2; COMMIT"),
                vec![ali.clone()],
            ),
            (
                format!("SELECT count(*) AS c FROM {name}"),
                vec![json!({ "c": 2 })],
            ),
        ] {
            assert_both(&server, None, &sql, expected).await;
        }
        let star = format!("SELECT * FROM {name} WHERE a = 2");
        assert_both(&server, None, &star, http_rows(&server, None, &star).await).await;
        // Timeseries is append-only.
        if tag != "timeseries" {
            let update = format!("UPDATE {name} SET a = 2 WHERE id = '1'");
            let update = match tag {
                "kv" => update.replace("id =", "key ="),
                _ => update,
            };
            assert_both(
                &server,
                None,
                &format!("{update} RETURNING name AS who"),
                vec![json!({ "who": "ali" })],
            )
            .await;
            assert_both(
                &server,
                None,
                &update,
                http_rows(&server, None, &update).await,
            )
            .await;
        }
    }
    assert_both(
        &server,
        None,
        "SELECT id, name AS who FROM ws8_vector \
         ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) LIMIT 1",
        vec![json!({ "id": "1", "who": "ali" })],
    )
    .await;
}

/// Array slices and graph matches answer an array too, as a listing does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ws_result_is_an_array_for_array_graph_and_listing_reads() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE ARRAY ws8_arr DIMS (x INT64 [0..3]) ATTRS (a INT64) TILE_EXTENTS (4)",
        "INSERT INTO ARRAY ws8_arr COORDS (0) VALUES (2)",
        "CREATE COLLECTION ws8_g WITH (engine='document_schemaless')",
        "INSERT INTO ws8_g (id, n) VALUES ('p', 1), ('q', 2)",
        "GRAPH INSERT EDGE IN 'ws8_g' FROM 'p' TO 'q' TYPE 'k'",
    ] {
        exec(&server, sql).await;
    }
    for (sql, expected) in [
        (
            "SELECT x AS px, a AS v FROM ARRAY_SLICE('ws8_arr', '{x: [0, 3]}')",
            vec![json!({ "px": 0, "v": 2 })],
        ),
        (
            "SELECT x AS px, a AS v FROM ARRAY_SLICE('ws8_arr', '{x: [3, 3]}')",
            vec![],
        ),
        (
            "MATCH (x)-[e:k]->(y) RETURN x AS src, y AS dst",
            vec![json!({ "src": "p", "dst": "q" })],
        ),
        ("MATCH (x)-[e:zz]->(y) RETURN x AS src, y AS dst", vec![]),
        ("SHOW TOPICS", vec![]),
    ] {
        assert_both(&server, None, sql, expected).await;
    }
}
