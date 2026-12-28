// SPDX-License-Identifier: BUSL-1.1

//! `GRAPH INSERT EDGE` must reject unquoted `NULL` (and bound null parameters)
//! for collection, endpoint, label, and id clauses while continuing to accept
//! the quoted literal `'NULL'`.

use crate::harness::TestServer;

#[tokio::test]
async fn graph_insert_edge_rejects_null_and_allows_quoted_null() {
    let server = TestServer::start().await;
    server
        .client
        .simple_query("CREATE COLLECTION g (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .expect("create collection");
    server
        .client
        .simple_query("INSERT INTO g (id) VALUES ('a'), ('b')")
        .await
        .expect("insert nodes");

    for sql in [
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO NULL TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM NULL TO 'b' TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE NULL",
        "GRAPH INSERT EDGE IN NULL FROM 'a' TO 'b' TYPE 'knows'",
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'knows' ID null",
    ] {
        let err = server
            .client
            .simple_query(sql)
            .await
            .expect_err("bare NULL must be refused");
        let db_err = err.as_db_error().expect("must return db error");
        assert!(
            db_err.message().contains("must not be NULL"),
            "unexpected error for {sql}: {} ({})",
            db_err.code().code(),
            db_err.message()
        );
    }

    // Extended protocol: bound NULL parameter must be refused too.
    let null_val: Option<&str> = None;
    let err = server
        .client
        .execute(
            "GRAPH INSERT EDGE IN 'g' FROM $1 TO $2 TYPE 'knows'",
            &[&null_val, &"b"],
        )
        .await
        .expect_err("bound NULL parameter must be refused");
    let db_err = err.as_db_error().expect("must return db error");
    assert!(
        db_err.message().contains("must not be NULL"),
        "unexpected error for bound NULL: {} ({})",
        db_err.code().code(),
        db_err.message()
    );

    // No bogus 'NULL' node connects 'a' and 'b'.
    let path_rows = server
        .query_text("GRAPH PATH FROM 'a' TO 'b' IN 'g' MAX_DEPTH 5 LABEL 'knows'")
        .await
        .expect("graph path");
    assert!(
        path_rows.iter().all(|row| !row.contains("NULL")),
        "a and b must not connect through NULL: {path_rows:?}"
    );

    // Quoted literal 'NULL' stays a valid node id.
    let quoted_null = Some("NULL");
    server
        .client
        .execute(
            "GRAPH INSERT EDGE IN 'g' FROM $1 TO $2 TYPE 'knows'",
            &[&quoted_null, &"b"],
        )
        .await
        .expect("quoted literal 'NULL' must remain valid");
}
