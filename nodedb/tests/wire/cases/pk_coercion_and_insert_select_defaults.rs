// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#794` (numeric/text PK literal coercion across
//! PointGet, Scan, Aggregate, Join, and DML) and `#798` (`INSERT INTO ...
//! SELECT` column `DEFAULT` materialization and `NOT NULL` enforcement).

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_794_bigint_and_text_pk_coerce_consistently() {
    let srv = TestServer::start().await;

    // 1. document_strict with BIGINT PK
    srv.exec(
        "CREATE COLLECTION c794_strict (id BIGINT PRIMARY KEY, n BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c794_strict");
    srv.exec("INSERT INTO c794_strict (id, n) VALUES (1, 5), (2, 10), (3, 15)")
        .await
        .expect("seed c794_strict");

    let point = srv
        .client
        .query("SELECT id FROM c794_strict WHERE id = '1'", &[])
        .await
        .expect("point get");
    assert_eq!(point.len(), 1);

    let count = srv
        .client
        .query_one("SELECT count(*) FROM c794_strict WHERE id = '1'", &[])
        .await
        .expect("count where id = '1'");
    assert_eq!(count.get::<_, i64>(0), 1);

    let and_rows = srv
        .client
        .query("SELECT id FROM c794_strict WHERE id = '1' AND n = 5", &[])
        .await
        .expect("id = '1' AND n = 5");
    assert_eq!(and_rows.len(), 1);

    let in_rows = srv
        .client
        .query("SELECT id FROM c794_strict WHERE id IN ('1', '2')", &[])
        .await
        .expect("id IN ('1', '2')");
    assert_eq!(in_rows.len(), 2);

    let between_rows = srv
        .client
        .query(
            "SELECT id FROM c794_strict WHERE id BETWEEN '1' AND '2'",
            &[],
        )
        .await
        .expect("id BETWEEN '1' AND '2'");
    assert_eq!(between_rows.len(), 2);

    let ne_rows = srv
        .client
        .query("SELECT id FROM c794_strict WHERE id <> '1'", &[])
        .await
        .expect("id <> '1'");
    assert_eq!(ne_rows.len(), 2);

    let join_rows = srv
        .client
        .query(
            "SELECT a.id FROM c794_strict a JOIN c794_strict b ON a.id = b.id WHERE a.id = '1'",
            &[],
        )
        .await
        .expect("join where a.id = '1'");
    assert_eq!(join_rows.len(), 1);

    let updated = srv
        .client
        .execute("UPDATE c794_strict SET n = 99 WHERE id IN ('1', '2')", &[])
        .await
        .expect("update where id IN ('1', '2')");
    assert_eq!(updated, 2);

    let deleted = srv
        .client
        .execute("DELETE FROM c794_strict WHERE id > '1'", &[])
        .await
        .expect("delete where id > '1'");
    assert_eq!(deleted, 2);

    let bad_err = srv
        .client
        .query("SELECT id FROM c794_strict WHERE id = 'abc'", &[])
        .await
        .expect_err("non-numeric literal on BIGINT PK must fail with 22P02");
    assert_eq!(
        bad_err.as_db_error().map(|e| e.code().code()),
        Some("22P02"),
        "expected 22P02, got {bad_err}"
    );

    // 2. TEXT PK compared with integer literal must refuse with 42883 on both PointGet and count(*)
    srv.exec(
        "CREATE COLLECTION c794_text (id TEXT PRIMARY KEY, n BIGINT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c794_text");
    srv.exec("INSERT INTO c794_text (id, n) VALUES ('1', 5)")
        .await
        .expect("seed c794_text");

    for q in [
        "SELECT id FROM c794_text WHERE id = 1",
        "SELECT count(*) FROM c794_text WHERE id = 1",
    ] {
        let err = srv
            .client
            .query(q, &[])
            .await
            .expect_err("TEXT PK = integer must fail with 42883");
        assert_eq!(
            err.as_db_error().map(|e| e.code().code()),
            Some("42883"),
            "{q}: expected 42883, got {err}"
        );
    }

    // 3. KV and Columnar with BIGINT PK
    srv.exec("CREATE COLLECTION c794_kv (id BIGINT PRIMARY KEY, v TEXT) WITH (engine='kv')")
        .await
        .expect("create c794_kv");
    srv.exec("INSERT INTO c794_kv (id, v) VALUES (1, 'a'), (2, 'b')")
        .await
        .expect("seed c794_kv");
    let kv_cnt = srv
        .client
        .query_one("SELECT count(*) FROM c794_kv WHERE id = '1'", &[])
        .await
        .expect("kv count");
    assert_eq!(kv_cnt.get::<_, i64>(0), 1);

    srv.exec(
        "CREATE COLLECTION c794_col (id BIGINT PRIMARY KEY, v BIGINT) WITH (engine='columnar')",
    )
    .await
    .expect("create c794_col");
    srv.exec("INSERT INTO c794_col (id, v) VALUES (1, 10), (2, 20)")
        .await
        .expect("seed c794_col");
    let col_cnt = srv
        .client
        .query_one("SELECT count(*) FROM c794_col WHERE id = '1'", &[])
        .await
        .expect("columnar count");
    assert_eq!(col_cnt.get::<_, i64>(0), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn issue_798_insert_select_fills_defaults_and_preserves_explicit_nulls() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION c798_src (id BIGINT PRIMARY KEY, note TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c798_src");
    srv.exec("INSERT INTO c798_src (id, note) VALUES (1, 'hello'), (2, NULL)")
        .await
        .expect("seed c798_src");

    // 1. Strict target with NOT NULL DEFAULT, nullable DEFAULT, and volatile DEFAULT
    srv.exec(
        "CREATE COLLECTION c798_strict (\
         id BIGINT PRIMARY KEY, \
         status TEXT NOT NULL DEFAULT 'active', \
         note TEXT DEFAULT 'fallback', \
         token TEXT NOT NULL DEFAULT gen_random_uuid()\
         ) WITH (engine='document_strict')",
    )
    .await
    .expect("create c798_strict");

    srv.exec("INSERT INTO c798_strict (id) SELECT id FROM c798_src ORDER BY id")
        .await
        .expect("insert select omitted defaults");
    let rows = srv
        .client
        .query(
            "SELECT id, status, note, token FROM c798_strict ORDER BY id",
            &[],
        )
        .await
        .expect("read c798_strict");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(1), "active");
    assert_eq!(
        rows[0].get::<_, Option<String>>(2).as_deref(),
        Some("fallback")
    );
    let t0: String = rows[0].get(3);
    let t1: String = rows[1].get(3);
    assert!(
        !t0.is_empty() && !t1.is_empty() && t0 != t1,
        "volatile default must differ per row"
    );

    // 2. Explicit NULL selected into defaulted column stays NULL (never overwritten by DEFAULT)
    srv.exec(
        "CREATE COLLECTION c798_null (id BIGINT PRIMARY KEY, note TEXT DEFAULT 'fallback') \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c798_null");
    srv.exec("INSERT INTO c798_null (id, note) SELECT id, note FROM c798_src ORDER BY id")
        .await
        .expect("insert select with explicit null");
    let null_rows = srv
        .client
        .query("SELECT id, note FROM c798_null ORDER BY id", &[])
        .await
        .expect("read c798_null");
    assert_eq!(
        null_rows[0].get::<_, Option<String>>(1).as_deref(),
        Some("hello")
    );
    assert_eq!(null_rows[1].get::<_, Option<String>>(1), None);

    // 3. SELECT * from narrower closed-schema source fills omitted DEFAULTs
    srv.exec(
        "CREATE COLLECTION c798_star (\
         id BIGINT PRIMARY KEY, \
         note TEXT DEFAULT 'fallback', \
         status TEXT NOT NULL DEFAULT 'new'\
         ) WITH (engine='document_strict')",
    )
    .await
    .expect("create c798_star");
    srv.exec("INSERT INTO c798_star SELECT * FROM c798_src")
        .await
        .expect("insert select *");
    let star_rows = srv
        .client
        .query("SELECT id, note, status FROM c798_star ORDER BY id", &[])
        .await
        .expect("read c798_star");
    assert_eq!(star_rows.len(), 2);
    assert_eq!(
        star_rows[0].get::<_, Option<String>>(1).as_deref(),
        Some("hello")
    );
    assert_eq!(star_rows[1].get::<_, Option<String>>(1), None);
    assert_eq!(star_rows[0].get::<_, String>(2), "new");
    assert_eq!(star_rows[1].get::<_, String>(2), "new");

    // 4. Omitted NOT NULL column without DEFAULT fails with 23502
    srv.exec(
        "CREATE COLLECTION c798_req (id BIGINT PRIMARY KEY, req TEXT NOT NULL) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create c798_req");
    let err = srv
        .client
        .execute("INSERT INTO c798_req (id) SELECT id FROM c798_src", &[])
        .await
        .expect_err("omitted NOT NULL without default must fail");
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("23502"),
        "expected 23502, got {err}"
    );

    // 5. Schemaless target with declared DEFAULT
    srv.exec(
        "CREATE COLLECTION c798_loose (id BIGINT PRIMARY KEY, status TEXT DEFAULT 'open') \
         WITH (engine='document_schemaless')",
    )
    .await
    .expect("create c798_loose");
    srv.exec("INSERT INTO c798_loose (id) SELECT id FROM c798_src ORDER BY id")
        .await
        .expect("schemaless insert select");
    let loose_rows = srv
        .client
        .query("SELECT id, status FROM c798_loose ORDER BY id", &[])
        .await
        .expect("read c798_loose");
    assert_eq!(loose_rows.len(), 2);
    assert_eq!(
        loose_rows[0].get::<_, Option<String>>(1).as_deref(),
        Some("open")
    );
    assert_eq!(
        loose_rows[1].get::<_, Option<String>>(1).as_deref(),
        Some("open")
    );
}
