// SPDX-License-Identifier: BUSL-1.1

//! `CREATE TRIGGER ... WITH (EXECUTION = SYNC | DEFERRED | ASYNC)` selects the
//! trigger's execution mode, as the `SYNC` and `DEFERRED` prefixes do. A
//! statement whose clauses disagree, repeat or name nothing known is refused
//! and registers no trigger.

use std::time::Duration;

use crate::harness::TestServer;

const STRICT: &str = "(id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')";

/// The DDL of one collection or array per engine, each with the name it
/// creates.
const ENGINES: [(&str, &str); 9] = [
    (
        "e_strict",
        "CREATE COLLECTION e_strict (id TEXT PRIMARY KEY, v INT) \
         WITH (engine='document_strict')",
    ),
    ("e_schemaless", "CREATE COLLECTION e_schemaless"),
    (
        "e_columnar",
        "CREATE COLLECTION e_columnar (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
    ),
    (
        "e_kv",
        "CREATE COLLECTION e_kv (key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
    ),
    (
        "e_timeseries",
        "CREATE COLLECTION e_timeseries COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    ),
    (
        "e_spatial",
        "CREATE COLLECTION e_spatial (id TEXT, location GEOMETRY SPATIAL_INDEX, name TEXT) \
         WITH (engine='spatial')",
    ),
    (
        "e_vector",
        "CREATE COLLECTION e_vector (id STRING PRIMARY KEY, vec VECTOR(3), owner STRING) \
         WITH (engine='vector', primary='vector', vector_field='vec', dim=3, \
               payload_indexes=['owner'])",
    ),
    ("e_graph", "CREATE COLLECTION e_graph"),
    (
        "e_array",
        "CREATE ARRAY e_array DIMS (x INT64 [0..15]) ATTRS (v FLOAT64) TILE_EXTENTS (4)",
    ),
];

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn ids(server: &TestServer, collection: &str) -> Vec<String> {
    server
        .query_text(&format!("SELECT id FROM {collection} ORDER BY id"))
        .await
        .unwrap_or_else(|e| panic!("read {collection}: {e}"))
}

/// Wait until `collection` holds `id`.
async fn wait_for(server: &TestServer, collection: &str, id: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !ids(server, collection).await.iter().any(|row| row == id) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{collection} never received {id}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The `execution` column `SHOW TRIGGERS` answers for `name`.
async fn registered_mode(server: &TestServer, name: &str) -> String {
    let rows = server
        .query_named_rows("SHOW TRIGGERS")
        .await
        .unwrap_or_else(|e| panic!("SHOW TRIGGERS: {e}"));
    rows.iter()
        .find(|row| row.get("name").map(String::as_str) == Some(name))
        .and_then(|row| row.get("execution").cloned())
        .unwrap_or_else(|| panic!("SHOW TRIGGERS must list {name}: {rows:?}"))
}

/// On every engine the option registers the mode it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_execution_option_registers_its_mode_on_every_engine() {
    let server = TestServer::start().await;
    exec(&server, "CREATE COLLECTION trg_log").await;

    for (collection, ddl) in ENGINES {
        exec(&server, ddl).await;
        if collection == "e_graph" {
            exec(
                &server,
                "GRAPH INSERT EDGE IN 'e_graph' FROM 'a' TO 'b' TYPE 'knows'",
            )
            .await;
        }
        for mode in ["SYNC", "DEFERRED", "ASYNC"] {
            let name = format!("t_{collection}_{}", mode.to_ascii_lowercase());
            exec(
                &server,
                &format!(
                    "CREATE TRIGGER {name} AFTER INSERT ON {collection} FOR EACH ROW \
                     WITH (EXECUTION = {mode}) \
                     BEGIN INSERT INTO trg_log (id) VALUES (NEW.id); END"
                ),
            )
            .await;
            assert_eq!(registered_mode(&server, &name).await, mode, "{name}");
        }
    }
}

/// A trigger the option makes `SYNC` runs inside the statement's transaction:
/// its exception refuses the write, on the strict and the schemaless engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sync_trigger_named_by_the_option_refuses_the_write() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION s_strict {STRICT}")).await;
    exec(&server, "CREATE COLLECTION s_schemaless").await;

    for collection in ["s_strict", "s_schemaless"] {
        exec(
            &server,
            &format!(
                "CREATE TRIGGER guard_{collection} AFTER INSERT ON {collection} FOR EACH ROW \
                 WITH (EXECUTION = SYNC) \
                 BEGIN IF NEW.v < 0 THEN RAISE EXCEPTION 'negative v'; END IF; END"
            ),
        )
        .await;

        server
            .expect_error(
                &format!("INSERT INTO {collection} (id, v) VALUES ('bad', -1)"),
                "negative v",
            )
            .await;
        exec(
            &server,
            &format!("INSERT INTO {collection} (id, v) VALUES ('good', 1)"),
        )
        .await;

        assert_eq!(
            ids(&server, collection).await,
            vec!["good".to_string()],
            "{collection}"
        );
    }
}

/// A trigger the option makes `DEFERRED` fires for the rows a block commits,
/// and not for an autocommit row, on the strict and the schemaless engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deferred_trigger_named_by_the_option_fires_at_commit() {
    let server = TestServer::start().await;

    for (engine, shape) in [("strict", STRICT), ("schemaless", "")] {
        let source = format!("d_{engine}");
        let deferred = format!("d_{engine}_deferred");
        let control = format!("d_{engine}_control");
        for collection in [&source, &deferred, &control] {
            exec(&server, &format!("CREATE COLLECTION {collection} {shape}")).await;
        }
        exec(
            &server,
            &format!(
                "CREATE TRIGGER later_{engine} AFTER INSERT ON {source} FOR EACH ROW \
                 WITH (EXECUTION = DEFERRED) \
                 BEGIN INSERT INTO {deferred} (id, v) VALUES (NEW.id, NEW.v); END"
            ),
        )
        .await;
        // The ASYNC trigger shows when the Event Plane handled a row.
        exec(
            &server,
            &format!(
                "CREATE TRIGGER seen_{engine} AFTER INSERT ON {source} FOR EACH ROW \
                 BEGIN INSERT INTO {control} (id, v) VALUES (NEW.id, NEW.v); END"
            ),
        )
        .await;

        exec(
            &server,
            &format!("INSERT INTO {source} (id, v) VALUES ('auto', 1)"),
        )
        .await;
        wait_for(&server, &control, "auto").await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            ids(&server, &deferred).await.is_empty(),
            "{engine}: an autocommit row fires no DEFERRED trigger"
        );

        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("INSERT INTO {source} (id, v) VALUES ('blk', 2)"),
        )
        .await;
        assert!(
            ids(&server, &deferred).await.is_empty(),
            "{engine}: a DEFERRED trigger waits for COMMIT"
        );
        exec(&server, "COMMIT").await;
        wait_for(&server, &deferred, "blk").await;
        assert_eq!(
            ids(&server, &deferred).await,
            vec!["blk".to_string()],
            "{engine}"
        );
    }
}

/// Clauses that disagree, repeat or name nothing known are refused with a
/// syntax error. The parser reads them before any engine, so one collection
/// covers them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disagreeing_unknown_and_repeated_clauses_are_refused() {
    let server = TestServer::start().await;
    exec(&server, &format!("CREATE COLLECTION r_src {STRICT}")).await;

    for (prefix, clauses, expected) in [
        ("SYNC", "WITH (EXECUTION = DEFERRED)", "different modes"),
        ("DEFERRED", "WITH (EXECUTION = ASYNC)", "different modes"),
        ("", "WITH (MODE = SYNC)", "unknown WITH option 'MODE'"),
        ("", "WITH (EXECUTION = LATER)", "found 'LATER'"),
        (
            "",
            "WITH (EXECUTION = SYNC, EXECUTION = SYNC)",
            "EXECUTION given twice",
        ),
        (
            "",
            "WITH (EXECUTION = SYNC) WITH (EXECUTION = SYNC)",
            "WITH given twice",
        ),
        ("", "PRIORITY 1 PRIORITY 2", "PRIORITY given twice"),
    ] {
        let sql = format!(
            "CREATE {prefix} TRIGGER r_bad AFTER INSERT ON r_src FOR EACH ROW {clauses} \
             BEGIN RETURN; END"
        );
        let error = server
            .exec(&sql)
            .await
            .expect_err("the statement must be refused");
        assert!(
            error.contains(expected) && error.contains("SQLSTATE 42601"),
            "{sql}: {error}"
        );
    }

    let rows = server
        .query_named_rows("SHOW TRIGGERS")
        .await
        .expect("SHOW TRIGGERS");
    assert!(rows.is_empty(), "a refused statement registered: {rows:?}");
}
