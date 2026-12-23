// SPDX-License-Identifier: BUSL-1.1

//! #673: `SELECT id AS alias` must return the primary key, never the internal
//! surrogate, across document, columnar, and kv collections.

use crate::harness::TestServer;

#[tokio::test]
async fn id_alias_returns_primary_key_across_engines() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let coll = format!("docs_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap();
        srv.exec(&format!(
            "INSERT INTO {coll} (id, n) VALUES ('a', 1), ('b', 2)"
        ))
        .await
        .unwrap();

        // Scan with alias
        let r1 = srv
            .query_rows(&format!("SELECT id AS doc_id FROM {coll} ORDER BY n"))
            .await
            .unwrap();
        assert_eq!(r1, vec![vec!["a"], vec!["b"]], "engine={engine}");

        // Filtered scan
        let r2 = srv
            .query_rows(&format!("SELECT id AS doc_id FROM {coll} WHERE n = 1"))
            .await
            .unwrap();
        assert_eq!(r2, vec![vec!["a"]], "engine={engine}");

        // Point-get
        let r3 = srv
            .query_rows(&format!("SELECT id AS doc_id FROM {coll} WHERE id = 'a'"))
            .await
            .unwrap();
        assert_eq!(r3, vec![vec!["a"]], "engine={engine}");

        // Multiple aliases of id
        let r4 = srv
            .query_rows(&format!("SELECT id AS a, id AS b FROM {coll} ORDER BY n"))
            .await
            .unwrap();
        assert_eq!(r4, vec![vec!["a", "a"], vec!["b", "b"]], "engine={engine}");

        // Bare + aliased
        let r5 = srv
            .query_rows(&format!("SELECT id, id AS doc_id FROM {coll} ORDER BY n"))
            .await
            .unwrap();
        assert_eq!(r5, vec![vec!["a", "a"], vec!["b", "b"]], "engine={engine}");

        // Alias swap on scan
        let r6 = srv
            .query_rows(&format!("SELECT id AS n, n AS id FROM {coll} ORDER BY n"))
            .await
            .unwrap();
        assert_eq!(r6, vec![vec!["a", "1"], vec!["b", "2"]], "engine={engine}");

        // Alias swap on point-get
        let r7 = srv
            .query_rows(&format!(
                "SELECT id AS n, n AS id FROM {coll} WHERE id = 'a'"
            ))
            .await
            .unwrap();
        assert_eq!(r7, vec![vec!["a", "1"]], "engine={engine}");

        // Table-qualified alias
        let r8 = srv
            .query_rows(&format!("SELECT d.id AS doc_id FROM {coll} d ORDER BY d.n"))
            .await
            .unwrap();
        assert_eq!(r8, vec![vec!["a"], vec!["b"]], "engine={engine}");
    }
}

#[tokio::test]
async fn non_id_primary_key_alias_and_schemaless_star() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION custom_pk (key TEXT PRIMARY KEY, v INT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO custom_pk (key, v) VALUES ('k1', 10)")
        .await
        .unwrap();
    assert_eq!(
        srv.query_rows("SELECT key AS k FROM custom_pk")
            .await
            .unwrap(),
        vec![vec!["k1"]]
    );

    srv.exec("CREATE COLLECTION loose WITH (engine='document_schemaless')")
        .await
        .unwrap();
    srv.exec("INSERT INTO loose (v) VALUES (42)").await.unwrap();
    let star = srv.query_rows("SELECT * FROM loose").await.unwrap();
    assert_eq!(star.len(), 1);
    assert!(!star[0][0].is_empty());
}
