// SPDX-License-Identifier: BUSL-1.1

//! An expression answers the same with and without a FROM clause.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expression_answers_the_same_with_and_without_from() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION cso (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "INSERT INTO cso (id) VALUES ('a')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for (expr, expected) in [
        ("'abc' LIKE 'a%'", "t"),
        ("'abc' NOT LIKE 'b%'", "t"),
        ("'ABC' ILIKE 'a%'", "t"),
        ("'a%b' LIKE 'a!%b' ESCAPE '!'", "t"),
        ("3 IN (1, 2, 3)", "t"),
        ("3 BETWEEN 1 AND 5", "t"),
        ("'a' || 1", "a1"),
        ("1 || 'a'", "1a"),
        ("'a' || true", "atrue"),
        ("'3' + 5", "8"),
    ] {
        for sql in [format!("SELECT {expr}"), format!("SELECT {expr} FROM cso")] {
            assert_eq!(
                server.query_text(&sql).await.expect(&sql),
                [expected],
                "{sql}"
            );
        }
    }
}
