// SPDX-License-Identifier: BUSL-1.1

//! An `EMERGENCY LOCKDOWN` refuses one read of every engine to a user that is
//! not a superuser. The guard sits at request admission, before any engine
//! plans the statement, so each engine answers with the same refusal.

use crate::harness::TestServer;

const PASSWORD: &str = "Pw0rd-Pw0rd-1";

/// One setup statement list and one read per engine.
const ENGINES: &[(&str, &[&str], &str)] = &[
    (
        "document strict",
        &[
            "CREATE COLLECTION eng_doc_strict (id TEXT PRIMARY KEY, n INT) WITH (engine='document_strict')",
            "INSERT INTO eng_doc_strict (id, n) VALUES ('1', 10)",
        ],
        "SELECT n FROM eng_doc_strict",
    ),
    (
        "document schemaless",
        &[
            "CREATE COLLECTION eng_doc_sch WITH (engine='document_schemaless')",
            "INSERT INTO eng_doc_sch (id, v) VALUES ('1', 'a')",
        ],
        "SELECT v FROM eng_doc_sch",
    ),
    (
        "columnar",
        &[
            "CREATE COLLECTION eng_col (id INT PRIMARY KEY, age INT) WITH (engine='columnar')",
            "INSERT INTO eng_col (id, age) VALUES (1, 30)",
        ],
        "SELECT age FROM eng_col",
    ),
    (
        "kv",
        &[
            "CREATE COLLECTION eng_kv (id TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')",
            "INSERT INTO eng_kv (id, v) VALUES ('k1', 'v1')",
        ],
        "SELECT v FROM eng_kv WHERE id = 'k1'",
    ),
    (
        "vector",
        &[
            "CREATE COLLECTION eng_vec (id TEXT PRIMARY KEY, emb VECTOR(3)) WITH (engine='document_strict')",
            "CREATE VECTOR INDEX eng_vec_idx ON eng_vec (emb) WITH (metric='cosine')",
            "INSERT INTO eng_vec (id, emb) VALUES ('1', '[1.0, 0.0, 0.0]')",
        ],
        "SELECT id FROM eng_vec ORDER BY COSINE_DISTANCE(emb, '[1.0, 0.0, 0.0]') LIMIT 1",
    ),
    (
        "graph",
        &[
            "CREATE COLLECTION eng_graph",
            "GRAPH INSERT EDGE IN 'eng_graph' FROM 'a' TO 'b' TYPE 'LINK'",
        ],
        "GRAPH TRAVERSE IN 'eng_graph' FROM 'a' DEPTH 1",
    ),
    (
        "timeseries",
        &[
            "CREATE COLLECTION eng_ts (id TEXT, ts BIGINT TIME_KEY, val FLOAT) WITH (engine='timeseries')",
            "INSERT INTO eng_ts (id, ts, val) VALUES ('s1', 1000, 1.5)",
        ],
        "SELECT val FROM eng_ts",
    ),
    (
        "array",
        &["CREATE ARRAY eng_arr DIMS (y INT64 [0..7]) ATTRS (payload STRING) TILE_EXTENTS (4)"],
        "SELECT * FROM eng_arr",
    ),
    (
        "spatial",
        &[
            "CREATE COLLECTION eng_sp (id TEXT PRIMARY KEY, loc GEOMETRY SPATIAL_INDEX) WITH (engine='spatial')",
            "INSERT INTO eng_sp (id, loc) VALUES ('p1', 'POINT(1 2)')",
        ],
        "SELECT id FROM eng_sp",
    ),
];

fn db_message(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => db.message().to_string(),
        None => e.to_string(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lockdown_refuses_one_read_of_every_engine() {
    let server = TestServer::start().await;
    for (engine, setup, _) in ENGINES {
        for sql in *setup {
            server
                .exec(sql)
                .await
                .unwrap_or_else(|e| panic!("{engine} setup {sql}: {e}"));
        }
    }
    server
        .exec(&format!("CREATE USER eng_user PASSWORD '{PASSWORD}'"))
        .await
        .expect("create the user");
    server
        .exec("GRANT ROLE readwrite TO eng_user")
        .await
        .expect("grant the role");
    let (user, handle) = server
        .connect_as("eng_user", PASSWORD)
        .await
        .expect("connect before the lockdown");

    server
        .exec("EMERGENCY LOCKDOWN REASON 'engines' TRANSIENT")
        .await
        .expect("lock the node");

    for (engine, _, read) in ENGINES {
        let error = user
            .simple_query(read)
            .await
            .expect_err(&format!("{engine}: the read is refused"));
        let message = db_message(&error);
        assert!(
            message.contains("emergency lockdown"),
            "{engine}: {message}"
        );
    }

    server
        .exec("EMERGENCY UNLOCK")
        .await
        .expect("unlock the node");
    // A superuser read of each engine still plans: the guard did not
    // damage the statements themselves.
    for (engine, _, read) in ENGINES {
        server
            .exec(read)
            .await
            .unwrap_or_else(|e| panic!("{engine}: {read}: {e}"));
    }
    handle.abort();
}
