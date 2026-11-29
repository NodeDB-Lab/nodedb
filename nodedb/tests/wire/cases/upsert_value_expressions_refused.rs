// SPDX-License-Identifier: BUSL-1.1

//! An `UPSERT ... VALUES` cell that is not a constant is refused, as the SQL
//! `INSERT` path refuses it. It is never stored as its own source text: a
//! row whose `created` column reads `now()` is a silent wrong write.
//!
//! Covered for every collection kind the `UPSERT` route serves: schemaless
//! documents, strict documents, and key-value rows. A constant expression
//! such as `upper('a')` still folds to its value.

use crate::harness::TestServer;

/// `(collection, DDL, key column)` for each collection kind under test.
const TARGETS: [(&str, &str, &str); 3] = [
    ("upx_schemaless", "CREATE COLLECTION upx_schemaless", "id"),
    (
        "upx_strict",
        "CREATE COLLECTION upx_strict (id TEXT PRIMARY KEY, created TEXT, n TEXT) \
         WITH (engine='document_strict')",
        "id",
    ),
    (
        "upx_kv",
        "CREATE COLLECTION upx_kv (key TEXT PRIMARY KEY, created TEXT, n TEXT) \
         WITH (engine='kv')",
        "key",
    ),
];

/// Every `(key, created, n)` row of `collection`.
async fn stored(server: &TestServer, collection: &str, key: &str) -> Vec<Vec<String>> {
    server
        .query_rows(&format!(
            "SELECT {key}, created, n FROM {collection} ORDER BY {key}"
        ))
        .await
        .unwrap_or_else(|e| panic!("read back {collection}: {e}"))
}

/// A cell that is a function the planner cannot fold, or a column reference,
/// is refused and leaves no row behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_non_constant_upsert_cell_is_refused() {
    let server = TestServer::start().await;
    for (collection, ddl, key) in TARGETS {
        server
            .exec(ddl)
            .await
            .unwrap_or_else(|e| panic!("create {collection}: {e}"));
        for cells in [
            "'k1', now(), 'x'",
            "gen_random_uuid(), 'x', 'y'",
            "'k2', 'x', 1 + other_col",
        ] {
            let sql = format!("UPSERT INTO {collection} ({key}, created, n) VALUES ({cells})");
            let result = server.exec(&sql).await;
            assert!(
                result.is_err(),
                "{sql} must be refused, not stored as source text; stored: {:?}",
                stored(&server, collection, key).await
            );
        }
        assert_eq!(
            stored(&server, collection, key).await,
            Vec::<Vec<String>>::new(),
            "no refused UPSERT may leave a row in {collection}"
        );
    }
}

/// `DEFAULT` is a keyword, not the text `'DEFAULT'`. Whatever the statement
/// does with it, the stored value is never that word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_default_cell_is_not_stored_as_its_keyword() {
    let server = TestServer::start().await;
    for (collection, ddl, key) in TARGETS {
        server
            .exec(ddl)
            .await
            .unwrap_or_else(|e| panic!("create {collection}: {e}"));
        let sql =
            format!("UPSERT INTO {collection} ({key}, created, n) VALUES ('k', DEFAULT, 'y')");
        let _ = server.exec(&sql).await;
        for row in stored(&server, collection, key).await {
            assert_ne!(
                row[1], "DEFAULT",
                "{sql} stored the keyword as text in {collection}"
            );
        }
    }
}

/// A literal row and a foldable constant expression still upsert, and a
/// second upsert on the same key replaces the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constant_cells_still_upsert() {
    let server = TestServer::start().await;
    for (collection, ddl, key) in TARGETS {
        server
            .exec(ddl)
            .await
            .unwrap_or_else(|e| panic!("create {collection}: {e}"));
        for sql in [
            format!("UPSERT INTO {collection} ({key}, created, n) VALUES ('k', 'x', 'y')"),
            format!("UPSERT INTO {collection} ({key}, created, n) VALUES ('k', 'x', upper('a'))"),
        ] {
            server
                .exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        assert_eq!(
            stored(&server, collection, key).await,
            vec![vec!["k".to_string(), "x".to_string(), "A".to_string()]],
            "the constant cells of {collection} must fold and replace the row"
        );
    }
}
