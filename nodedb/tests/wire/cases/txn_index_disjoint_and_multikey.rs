// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#801` (disjoint secondary-index reads commit
//! concurrently without false conflicts) and `#797` (`COUNT(*)` and single-key
//! `IN` / `OR` over Ready secondary indexes).

use crate::harness::TestServer;

#[tokio::test]
async fn disjoint_secondary_index_txns_commit_without_conflict() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION idx_conc \
             (id TEXT PRIMARY KEY, grp TEXT NOT NULL, val BIGINT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_conc_grp ON idx_conc (grp)")
        .await
        .expect("create index");

    for i in 0..8 {
        server
            .exec(&format!(
                "INSERT INTO idx_conc (id, grp, val) VALUES ('r{i}', 'g{i}', {i})"
            ))
            .await
            .expect("seed row");
    }

    let mut handles = Vec::new();
    for i in 0..8 {
        let (client, bg) = server
            .connect_as("nodedb", "")
            .await
            .expect("connect client");
        tokio::spawn(bg);
        handles.push(tokio::spawn(async move {
            client.simple_query("BEGIN").await?;
            let rows = client
                .simple_query(&format!("SELECT id, val FROM idx_conc WHERE grp = 'g{i}'"))
                .await?;
            assert!(
                rows.iter()
                    .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::Row(_)))
            );
            client
                .simple_query(&format!(
                    "UPDATE idx_conc SET val = {} WHERE id = 'r{i}'",
                    i + 100
                ))
                .await?;
            client.simple_query("COMMIT").await?;
            Ok::<(), tokio_postgres::Error>(())
        }));
    }

    for handle in handles {
        handle
            .await
            .expect("task join")
            .expect("disjoint indexed txn must commit without 40001");
    }
}

#[tokio::test]
async fn count_star_and_single_key_in_use_ready_index() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION idx_797 \
             (id TEXT PRIMARY KEY, k BIGINT NOT NULL, note TEXT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_797_k ON idx_797 (k)")
        .await
        .expect("create index");
    for (id, k, note) in [("a", 1, "one"), ("b", 1, "uno"), ("c", 2, "two")] {
        server
            .exec(&format!(
                "INSERT INTO idx_797 (id, k, note) VALUES ('{id}', {k}, '{note}')"
            ))
            .await
            .expect("seed row");
    }

    let count_rows = server
        .query_rows("SELECT COUNT(*) FROM idx_797 WHERE k = 1")
        .await
        .expect("count query");
    assert_eq!(count_rows.len(), 1);
    assert_eq!(count_rows[0].first().map(|v| v.as_str()), Some("2"));

    let in_rows = server
        .query_rows("SELECT id FROM idx_797 WHERE k IN (1, NULL) ORDER BY id")
        .await
        .expect("in query");
    assert_eq!(in_rows.len(), 2);

    let paren_pk = server
        .query_rows("SELECT id FROM idx_797 WHERE id = 'a' AND (note = 'one')")
        .await
        .expect("parenthesised pk conjunct");
    assert_eq!(paren_pk.len(), 1);
    assert_eq!(paren_pk[0].first().map(|v| v.as_str()), Some("a"));

    let null_in = server
        .query_rows("SELECT id FROM idx_797 WHERE k IN (NULL)")
        .await
        .expect("null in query");
    assert!(null_in.is_empty());

    let any_rows = server
        .query_rows("SELECT id FROM idx_797 WHERE k = ANY(ARRAY[1, 2]) ORDER BY id")
        .await
        .expect("any query");
    assert_eq!(any_rows.len(), 3);

    let or_rows = server
        .query_rows("SELECT id FROM idx_797 WHERE k = 1 OR k = 2 ORDER BY id")
        .await
        .expect("or query");
    assert_eq!(or_rows.len(), 3);

    let count_in = server
        .query_rows("SELECT COUNT(*) FROM idx_797 WHERE k IN (1, 2)")
        .await
        .expect("count in query");
    assert_eq!(count_in.len(), 1);
    assert_eq!(count_in[0].first().map(|v| v.as_str()), Some("3"));

    for sql in [
        "EXPLAIN SELECT id FROM idx_797 WHERE id = 'a' AND (note = 'one')",
        "EXPLAIN SELECT id FROM idx_797 WHERE id IN ('a', 'b')",
        "EXPLAIN SELECT id FROM idx_797 WHERE k IN (1, 2)",
        "EXPLAIN SELECT id FROM idx_797 WHERE k = ANY(ARRAY[1, 2])",
        "EXPLAIN SELECT id FROM idx_797 WHERE k = 1 OR k = 2",
        "EXPLAIN SELECT COUNT(*) FROM idx_797 WHERE k = 1",
        "EXPLAIN SELECT COUNT(*) FROM idx_797 WHERE k IN (1, 2)",
    ] {
        let plan_rows = server.query_rows(sql).await.expect("explain query");
        let plan_text: String = plan_rows
            .iter()
            .filter_map(|r| r.first().map(|v| v.as_str()))
            .collect::<Vec<_>>()
            .join("\n");
        let uses_index = plan_text.contains("PointGet")
            || plan_text.contains("IndexLookup")
            || plan_text.contains("IndexedFetch");
        assert!(
            uses_index,
            "expected index/point plan for `{sql}`, got:\n{plan_text}"
        );
    }
}

#[tokio::test]
async fn disjoint_multi_key_in_txns_commit_without_conflict() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION idx_in_conc \
             (id TEXT PRIMARY KEY, k BIGINT NOT NULL, val BIGINT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("CREATE INDEX idx_in_conc_k ON idx_in_conc (k)")
        .await
        .expect("create index");

    for (id, k) in [("a", 1), ("b", 2), ("c", 3), ("d", 4)] {
        server
            .exec(&format!(
                "INSERT INTO idx_in_conc (id, k, val) VALUES ('{id}', {k}, 0)"
            ))
            .await
            .expect("seed row");
    }

    let (client_a, bg_a) = server.connect_as("nodedb", "").await.expect("connect A");
    let (client_b, bg_b) = server.connect_as("nodedb", "").await.expect("connect B");
    tokio::spawn(bg_a);
    tokio::spawn(bg_b);

    client_a.simple_query("BEGIN").await.expect("begin A");
    client_b.simple_query("BEGIN").await.expect("begin B");

    client_a
        .simple_query("SELECT id FROM idx_in_conc WHERE k IN (1, 2)")
        .await
        .expect("select A");
    client_b
        .simple_query("SELECT id FROM idx_in_conc WHERE k IN (3, 4)")
        .await
        .expect("select B");

    client_a
        .simple_query("UPDATE idx_in_conc SET val = 10 WHERE id = 'a'")
        .await
        .expect("update A");
    client_b
        .simple_query("UPDATE idx_in_conc SET val = 20 WHERE id = 'c'")
        .await
        .expect("update B");

    client_a.simple_query("COMMIT").await.expect("commit A");
    client_b.simple_query("COMMIT").await.expect("commit B");
}
