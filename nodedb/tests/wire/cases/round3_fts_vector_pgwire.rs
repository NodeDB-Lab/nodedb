// SPDX-License-Identifier: BUSL-1.1

//! Round 3 regression tests:
//! - `#731`: Fuzzy FTS matches 1-edit typos in stemmed words.
//! - `#729`: PostgreSQL `{1,0.5,0}` vector text is accepted on write-back.
//! - `#730`: Scalar/vector/spatial/FTS functions report non-text OIDs.
//! - `#725`: Extended protocol `GRAPH TRAVERSE`/`NEIGHBORS`/`PATH` with bound `LABEL` sends `RowDescription`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fuzzy_fts_matches_stemmed_typos() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION fts_731 (id TEXT PRIMARY KEY, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX ON fts_731 (note)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO fts_731 (id, note) VALUES \
             ('1', 'learning'), ('2', 'running'), ('3', 'database'), \
             ('4', 'connections'), ('5', 'organization'), ('6', 'indexing')",
        )
        .await
        .unwrap();

    for (typo, expected) in [
        ("lerning", "1"),
        ("runing", "2"),
        ("databse", "3"),
        ("conections", "4"),
        ("orgnization", "5"),
        ("indxing", "6"),
    ] {
        let rows = server
            .query_rows(&format!(
                "SELECT id FROM fts_731 WHERE text_match(note, '{typo}', fuzzy => true)"
            ))
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![expected]],
            "typo '{typo}' must match row {expected}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_accepts_postgres_brace_output_text() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION vec_729 (id TEXT PRIMARY KEY, emb VECTOR(3)) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO vec_729 (id, emb) VALUES ('a', '{1,0.5,0}')")
        .await
        .unwrap();
    let rows = server
        .query_rows("SELECT id FROM vec_729 WHERE id = 'a'")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["a"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn function_results_report_typed_oids() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION fn_730 \
             (id TEXT PRIMARY KEY, body TEXT, n BIGINT, emb VECTOR(2), loc GEOMETRY) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SEARCH INDEX ON fn_730 (body)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO fn_730 (id, body, n, emb, loc) \
             VALUES ('a', 'machine learning', -4, '[1,0]', ST_Point(1,1))",
        )
        .await
        .unwrap();

    for (sql, expected_oid) in [
        ("SELECT coalesce(n, 0) FROM fn_730", 20),
        ("SELECT length(body) FROM fn_730", 20),
        (
            "SELECT vector_distance(emb, ARRAY[0.0,1.0]) FROM fn_730",
            701,
        ),
        ("SELECT ST_Distance(loc, ST_Point(1,2)) FROM fn_730", 701),
        ("SELECT ST_DWithin(loc, ST_Point(1,1), 5) FROM fn_730", 16),
        (
            "SELECT bm25_score(body, 'learning') FROM fn_730 WHERE text_match(body, 'learning')",
            701,
        ),
    ] {
        let stmt = server.client.prepare(sql).await.unwrap();
        assert_eq!(
            stmt.columns()[0].type_().oid(),
            expected_oid,
            "{sql}: expected OID {expected_oid}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_reads_with_bound_label_send_row_description() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION g_725").await.unwrap();
    server
        .exec("GRAPH INSERT EDGE IN 'g_725' FROM 'a' TO 'b' TYPE 'knows' PROPERTIES '{}'")
        .await
        .unwrap();

    let label = "knows".to_string();
    let a = "a".to_string();
    let b = "b".to_string();

    let r1 = server
        .client
        .query(
            "GRAPH TRAVERSE IN 'g_725' FROM 'a' DEPTH 2 LABEL $1 DIRECTION out",
            &[&label],
        )
        .await
        .unwrap();
    assert_eq!(r1.len(), 1);
    assert_eq!(r1[0].columns()[0].name(), "result");

    let r2 = server
        .client
        .query(
            "GRAPH NEIGHBORS IN 'g_725' OF $1 LABEL $2 DIRECTION out",
            &[&a, &label],
        )
        .await
        .unwrap();
    assert_eq!(r2.len(), 1);
    assert_eq!(r2[0].columns()[0].name(), "result");

    let r3 = server
        .client
        .query(
            "GRAPH PATH IN 'g_725' FROM $1 TO $2 MAX_DEPTH 3 LABEL $3",
            &[&a, &b, &label],
        )
        .await
        .unwrap();
    assert_eq!(r3.len(), 1);
    assert_eq!(r3[0].columns()[0].name(), "result");
}
