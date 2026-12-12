// SPDX-License-Identifier: BUSL-1.1

//! A `VALUES` row with more or fewer values than the named column list is
//! refused on every engine. The refused statement stores nothing.

use crate::harness::TestServer;

const ENGINES: [(&str, &str, &str); 4] = [
    (
        "arity_strict",
        "(id TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
        "id",
    ),
    (
        "arity_schemaless",
        "(id TEXT PRIMARY KEY) WITH (engine='document_schemaless')",
        "id",
    ),
    (
        "arity_columnar",
        "(id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
        "id",
    ),
    (
        "arity_kv",
        "(key TEXT PRIMARY KEY, v INT) WITH (engine='kv')",
        "key",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_that_does_not_match_the_column_list_is_refused_on_every_engine() {
    let server = TestServer::start().await;
    for (table, ddl, key) in ENGINES {
        server
            .exec(&format!("CREATE COLLECTION {table} {ddl}"))
            .await
            .unwrap_or_else(|e| panic!("create {table}: {e}"));
        for values in ["('a', 1, 2)", "('a')"] {
            for verb in ["INSERT", "UPSERT"] {
                server
                    .expect_error(
                        &format!("{verb} INTO {table} ({key}, v) VALUES {values}"),
                        "SQLSTATE 42601",
                    )
                    .await;
            }
        }
        let rows = server
            .query_text(&format!("SELECT count(*) FROM {table}"))
            .await
            .unwrap_or_else(|e| panic!("count {table}: {e}"));
        assert_eq!(rows, vec!["0".to_string()], "{table} stores nothing");
    }
}
