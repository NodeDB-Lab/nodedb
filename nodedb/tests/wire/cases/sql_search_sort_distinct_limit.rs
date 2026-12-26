// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for Track 2:
//! - `#717`: `ORDER BY sparse_score(...)` without `LIMIT` returns all rows.
//! - `#713`: `ORDER BY vector_distance(...) DESC` and `ORDER BY sparse_score(...) ASC`.
//! - `#714`: `SELECT DISTINCT` with `ORDER BY vector_distance(...)` or `sparse_score(...)`.

use crate::harness::TestServer;

async fn ids(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sparse_search_without_limit_and_asc_order() {
    let srv = TestServer::start().await;
    srv.exec("CREATE TABLE track2_sparse (id TEXT PRIMARY KEY, terms SPARSEVECTOR, category TEXT)")
        .await
        .expect("create track2_sparse");

    for i in 1..=12u32 {
        let cat = if i % 2 == 0 { "even" } else { "odd" };
        srv.exec(&format!(
            "INSERT INTO track2_sparse (id, terms, category) \
             VALUES ('d{i:02}', '{{1: {i}.0}}', '{cat}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert d{i:02}: {e}"));
    }

    // #717: no LIMIT returns all 12 rows (previously truncated to 10).
    let all = ids(
        &srv,
        "SELECT id FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') DESC",
    )
    .await;
    assert_eq!(all.len(), 12);
    assert_eq!(all[0], "d12");
    assert_eq!(all[11], "d01");

    // #717: OFFSET without LIMIT returns remaining 7 rows.
    let offset_rows = ids(
        &srv,
        "SELECT id FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') DESC OFFSET 5",
    )
    .await;
    assert_eq!(offset_rows.len(), 7);
    assert_eq!(offset_rows[0], "d07");
    assert_eq!(offset_rows[6], "d01");

    // #717: LIMIT 0 returns 0 rows.
    let zero_rows = ids(
        &srv,
        "SELECT id FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 0",
    )
    .await;
    assert!(zero_rows.is_empty());

    // #713: ASC returns lowest scores first.
    let asc = ids(
        &srv,
        "SELECT id FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') ASC LIMIT 2",
    )
    .await;
    assert_eq!(asc, vec!["d01", "d02"]);

    // #714: DISTINCT with sparse_score is refused, subquery works.
    let err = srv
        .exec("SELECT DISTINCT category FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') DESC")
        .await
        .expect_err("DISTINCT + sparse_score must be refused");
    assert!(
        err.contains("DISTINCT"),
        "expected DISTINCT error, got: {err}"
    );
    let distinct_sub = ids(
        &srv,
        "SELECT DISTINCT category FROM (SELECT category FROM track2_sparse ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 6) s",
    )
    .await;
    assert_eq!(distinct_sub.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vector_distance_desc_and_distinct_refusal() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE TABLE track2_vec (id TEXT PRIMARY KEY, emb VECTOR(2), grp TEXT) \
         WITH (engine = 'vector', primary = 'vector', vector_field = 'emb', dim = 2, metric = 'l2')",
    )
    .await
    .expect("create track2_vec");

    for (id, x, grp) in [
        ("v1", 1.0, "a"),
        ("v2", 2.0, "a"),
        ("v3", 3.0, "b"),
        ("v4", 10.0, "b"),
    ] {
        srv.exec(&format!(
            "INSERT INTO track2_vec (id, emb, grp) VALUES ('{id}', '[{x}, 0.0]', '{grp}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert {id}: {e}"));
    }

    let desc = ids(
        &srv,
        "SELECT id FROM track2_vec ORDER BY vector_distance(emb, '[0.0, 0.0]') DESC LIMIT 2",
    )
    .await;
    assert_eq!(desc, vec!["v4", "v3"]);

    let asc = ids(
        &srv,
        "SELECT id FROM track2_vec ORDER BY vector_distance(emb, '[0.0, 0.0]') ASC LIMIT 2",
    )
    .await;
    assert_eq!(asc, vec!["v1", "v2"]);

    let err = srv
        .exec("SELECT DISTINCT grp FROM track2_vec ORDER BY vector_distance(emb, '[0.0, 0.0]') LIMIT 2")
        .await
        .expect_err("DISTINCT + vector_distance must be refused");
    assert!(
        err.contains("DISTINCT"),
        "expected DISTINCT error, got: {err}"
    );
}
