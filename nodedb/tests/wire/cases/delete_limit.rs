// SPDX-License-Identifier: BUSL-1.1

//! `DELETE ... LIMIT <n>` removes at most `n` matching rows on every engine.

use crate::harness::TestServer;
use tokio_postgres::SimpleQueryMessage;

/// One engine: its name, its extra column, the `WITH` options and the value
/// each row holds in the extra column.
struct Engine {
    name: &'static str,
    column: &'static str,
    options: &'static str,
    value: &'static str,
}

const ENGINES: &[Engine] = &[
    Engine {
        name: "strict",
        column: "x BIGINT",
        options: "engine='document_strict'",
        value: "1",
    },
    Engine {
        name: "schemaless",
        column: "x BIGINT",
        options: "engine='document_schemaless'",
        value: "1",
    },
    Engine {
        name: "columnar",
        column: "x BIGINT",
        options: "engine='columnar'",
        value: "1",
    },
    Engine {
        name: "kv",
        column: "x BIGINT",
        options: "engine='kv'",
        value: "1",
    },
    Engine {
        name: "spatial",
        column: "x GEOMETRY",
        options: "engine='spatial'",
        value: "ST_Point(1, 1)",
    },
    Engine {
        name: "vector",
        column: "x VECTOR(2) NOT NULL",
        options: "engine='vector', vector_field='x', dim=2",
        value: "'[1,0]'",
    },
];

/// The rows each fixture holds: `r1` to `r5`, with `n` from 1 to 5.
const ROWS: u64 = 5;

/// A statement and the number of rows it removes from a fixture.
const SHAPES: &[(&str, u64)] = &[
    ("DELETE FROM {t} WHERE n >= 1 LIMIT 2", 2),
    ("DELETE FROM {t} LIMIT 1", 1),
    ("DELETE FROM {t} WHERE n >= 1 LIMIT 0", 0),
    ("DELETE FROM {t} LIMIT 0", 0),
    ("DELETE FROM {t} WHERE n >= 4 LIMIT 9", 2),
    ("DELETE FROM {t} WHERE id = 'r1' LIMIT 0", 0),
    ("DELETE FROM {t} WHERE id IN ('r1', 'r2', 'r3') LIMIT 1", 1),
    // A key that names no row does not use up the limit.
    ("DELETE FROM {t} WHERE id IN ('zz', 'r2') LIMIT 1", 1),
    (
        "DELETE FROM {t} WHERE id IN (SELECT id FROM {t} WHERE n >= 2) LIMIT 1",
        1,
    ),
    ("DELETE FROM {t} AS d WHERE d.n >= 1 LIMIT 2", 2),
];

async fn fixture(srv: &TestServer, table: &str, engine: &Engine) {
    srv.exec(&format!(
        "CREATE COLLECTION {table} (id TEXT PRIMARY KEY, n BIGINT, {}) WITH ({})",
        engine.column, engine.options
    ))
    .await
    .unwrap_or_else(|e| panic!("create {table}: {e:?}"));
    for n in 1..=ROWS {
        srv.exec(&format!(
            "INSERT INTO {table} (id, n, x) VALUES ('r{n}', {n}, {})",
            engine.value
        ))
        .await
        .unwrap_or_else(|e| panic!("insert into {table}: {e:?}"));
    }
}

async fn rows_left(srv: &TestServer, table: &str) -> u64 {
    srv.query_rows(&format!("SELECT id FROM {table} WHERE n >= 0"))
        .await
        .unwrap_or_else(|e| panic!("read {table}: {e}"))
        .len() as u64
}

/// Run `sql`. Returns the count of its command tag and the rows it returned.
async fn run(srv: &TestServer, sql: &str) -> (u64, u64) {
    let messages = srv
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e:?}"));
    let mut tag = 0;
    let mut rows = 0;
    for message in &messages {
        match message {
            SimpleQueryMessage::CommandComplete(n) => tag = *n,
            SimpleQueryMessage::Row(_) => rows += 1,
            _ => {}
        }
    }
    (tag, rows)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limited_delete_removes_at_most_its_limit_on_every_engine() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        for (i, (shape, removed)) in SHAPES.iter().enumerate() {
            let table = format!("dl_{}_{i}", engine.name);
            fixture(&srv, &table, engine).await;
            let sql = shape.replace("{t}", &table);
            assert_eq!(run(&srv, &sql).await.0, *removed, "tag of `{sql}`");
            assert_eq!(rows_left(&srv, &table).await, ROWS - removed, "`{sql}`");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limited_delete_returns_the_rows_it_removed() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        let table = format!("dr_{}", engine.name);
        fixture(&srv, &table, engine).await;
        let sql = format!("DELETE FROM {table} WHERE n >= 1 RETURNING id LIMIT 2");
        assert_eq!(run(&srv, &sql).await.1, 2, "`{sql}`");
        assert_eq!(rows_left(&srv, &table).await, ROWS - 2, "`{sql}`");
    }
}

/// The block's own rows count: its insert is a candidate, and a rollback
/// brings every row back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limited_delete_in_a_block_follows_the_block() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        for (end, left) in [("COMMIT", ROWS - 2), ("ROLLBACK", ROWS)] {
            let table = format!("db_{}_{}", engine.name, end.to_lowercase());
            fixture(&srv, &table, engine).await;
            let delete = format!("DELETE FROM {table} WHERE n >= 1 LIMIT 2");
            run(&srv, "BEGIN").await;
            assert_eq!(run(&srv, &delete).await.0, 2, "`{delete}`");
            run(&srv, end).await;
            assert_eq!(rows_left(&srv, &table).await, left, "`{delete}` {end}");
        }
    }
}
