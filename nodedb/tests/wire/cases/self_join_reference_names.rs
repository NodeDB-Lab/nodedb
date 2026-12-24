// SPDX-License-Identifier: BUSL-1.1

//! A join reads each relation by its alias, else its name: a collection joined
//! to itself, and an alias spelled as another collection's name, both read the
//! rows their own reference names.

use crate::harness::TestServer;

/// Statement texts tried per shape. One text keeps one plan, so a lookup that
/// depends on map order shows only across several texts.
const TEXTS: usize = 24;

async fn exec(srv: &TestServer, sql: &str) {
    srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn assert_one_row(srv: &TestServer, select: &str, expected: &[&str]) {
    for n in 0..TEXTS {
        let sql = format!("{select} <> 'none{n}'");
        let rows = srv
            .query_rows(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows, vec![expected.to_vec()], "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_reads_each_relation_by_its_reference_name() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION sj_s (id TEXT PRIMARY KEY, z INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sj_r (id TEXT PRIMARY KEY, w INT) WITH (engine='document_strict')",
        "CREATE COLLECTION sj_out (id TEXT PRIMARY KEY, w INT) WITH (engine='document_strict')",
        "INSERT INTO sj_s (id, z) VALUES ('a', 1)",
        "INSERT INTO sj_r (id, w) VALUES ('a', 10)",
    ] {
        exec(&srv, sql).await;
    }

    assert_one_row(
        &srv,
        "SELECT sj_r.w, r2.w FROM sj_s JOIN sj_r ON sj_s.id = sj_r.id \
         JOIN sj_r AS r2 ON r2.id = sj_s.id WHERE sj_s.id",
        &["10", "10"],
    )
    .await;
    assert_one_row(
        &srv,
        "SELECT sj_r.z, x.w FROM sj_s AS sj_r JOIN sj_r AS x ON sj_r.id = x.id WHERE sj_r.id",
        &["1", "10"],
    )
    .await;
    assert_one_row(
        &srv,
        "SELECT a.w, sj_r.z FROM sj_r AS a JOIN sj_s AS sj_r ON a.id = sj_r.id WHERE a.id",
        &["10", "1"],
    )
    .await;

    exec(
        &srv,
        "INSERT INTO sj_out (id, w) SELECT sj_s.id, sj_r.w FROM sj_s \
         JOIN sj_r ON sj_s.id = sj_r.id JOIN sj_r AS r2 ON r2.id = sj_s.id",
    )
    .await;
    assert_one_row(&srv, "SELECT w FROM sj_out WHERE id", &["10"]).await;
}
