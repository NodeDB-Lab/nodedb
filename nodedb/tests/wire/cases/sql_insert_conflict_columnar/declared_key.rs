// SPDX-License-Identifier: BUSL-1.1

use crate::harness::TestServer;

// ── Natural-key PRIMARY KEY on a non-`id` column ────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_natural_key_pk_on_non_id_column_keeps_distinct_rows() {
    // A PRIMARY KEY declared on a non-`id` column must drive row identity on
    // columnar too. Two rows with DISTINCT natural keys must both stay visible
    // — the built-in synthetic `id` (NULL for every row) must NOT make them
    // collide into a single tombstoned row (silent data loss).
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION metrics (\
                sku TEXT PRIMARY KEY, region TEXT, value FLOAT\
            ) WITH (engine='columnar')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE UNIQUE INDEX metrics_pk ON metrics (sku)")
        .await
        .unwrap();

    server
        .exec("INSERT INTO metrics (sku, region, value) VALUES ('a', 'us-east', 1.0)")
        .await
        .unwrap();
    // Distinct natural key: must NOT collide on an empty synthetic `id`.
    server
        .exec("INSERT INTO metrics (sku, region, value) VALUES ('b', 'us-west', 2.0)")
        .await
        .unwrap();

    let rows = server
        .query_rows("SELECT sku, region FROM metrics ORDER BY sku")
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        2,
        "both distinct natural-key rows must stay visible, got: {rows:?}"
    );
    assert_eq!(rows[0][0], "a", "got: {rows:?}");
    assert_eq!(rows[1][0], "b", "got: {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_natural_key_pk_on_non_id_column_keeps_distinct_rows() {
    // Spatial inherits columnar identity: a non-`id` PRIMARY KEY must keep
    // distinct natural-key rows distinct rather than colliding on synthetic id.
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION places (\
                code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, label TEXT\
            ) WITH (engine='spatial')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE UNIQUE INDEX places_pk ON places (code)")
        .await
        .unwrap();

    server
        .exec("INSERT INTO places (code, geom, label) VALUES ('p1', ST_Point(0.0, 0.0), 'origin')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO places (code, geom, label) VALUES ('p2', ST_Point(1.0, 1.0), 'other')")
        .await
        .unwrap();

    let rows = server
        .query_rows("SELECT code, label FROM places ORDER BY code")
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        2,
        "both distinct natural-key rows must stay visible, got: {rows:?}"
    );
    assert_eq!(rows[0][0], "p1", "got: {rows:?}");
    assert_eq!(rows[1][0], "p2", "got: {rows:?}");
}

// ── Declared non-`id` PRIMARY KEY is a uniqueness constraint ────────────────
//
// The natural-key tests above create a `UNIQUE INDEX` alongside the
// declaration, so they exercise the index rather than the declaration.
// `PRIMARY KEY` implies uniqueness on every engine, and declaring it is
// enough — these tests carry no index.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_declared_non_id_primary_key_refuses_duplicate() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION metrics_pk (\
                sku TEXT PRIMARY KEY, value FLOAT\
            ) WITH (engine='columnar')",
        )
        .await
        .unwrap();

    server
        .exec("INSERT INTO metrics_pk (sku, value) VALUES ('a', 1.0)")
        .await
        .unwrap();

    match server
        .client
        .simple_query("INSERT INTO metrics_pk (sku, value) VALUES ('a', 2.0)")
        .await
    {
        Ok(_) => panic!("expected unique_violation on the declared primary key, got success"),
        Err(e) => {
            let db_err = e.as_db_error().expect("expected DbError");
            assert_eq!(
                db_err.code().code(),
                "23505",
                "expected SQLSTATE 23505, got {}: {}",
                db_err.code().code(),
                db_err.message()
            );
        }
    }

    // The refused insert left one row under the key. A duplicate that commits
    // makes every later point read and keyed DML touch an unbounded row count.
    let rows = server
        .query_rows("SELECT value FROM metrics_pk WHERE sku = 'a'")
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "exactly one row may exist per declared primary key, got: {rows:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_declared_non_id_primary_key_refuses_duplicate() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION places_pk (\
                code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, label TEXT\
            ) WITH (engine='spatial')",
        )
        .await
        .unwrap();

    server
        .exec(
            "INSERT INTO places_pk (code, geom, label) VALUES ('p1', ST_Point(0.0, 0.0), 'origin')",
        )
        .await
        .unwrap();

    match server
        .client
        .simple_query(
            "INSERT INTO places_pk (code, geom, label) VALUES ('p1', ST_Point(1.0, 1.0), 'moved')",
        )
        .await
    {
        Ok(_) => panic!("expected unique_violation on the declared primary key, got success"),
        Err(e) => {
            let db_err = e.as_db_error().expect("expected DbError");
            assert_eq!(
                db_err.code().code(),
                "23505",
                "expected SQLSTATE 23505, got {}: {}",
                db_err.code().code(),
                db_err.message()
            );
        }
    }

    let rows = server
        .query_rows("SELECT label FROM places_pk WHERE code = 'p1'")
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "exactly one row may exist per declared primary key, got: {rows:?}"
    );
}

/// `ON CONFLICT` resolves against the declared key. The upsert path derives
/// identity through the same helper as the insert path, so it must recognise
/// the same conflict rather than appending a second row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_declared_non_id_primary_key_upsert_updates_in_place() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION metrics_up (\
                sku TEXT PRIMARY KEY, value FLOAT\
            ) WITH (engine='columnar')",
        )
        .await
        .unwrap();

    server
        .exec("INSERT INTO metrics_up (sku, value) VALUES ('a', 1.0)")
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO metrics_up (sku, value) VALUES ('a', 7.0) \
             ON CONFLICT (sku) DO UPDATE SET value = EXCLUDED.value",
        )
        .await
        .unwrap();

    let rows = server
        .query_rows("SELECT value FROM metrics_up WHERE sku = 'a'")
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        1,
        "the upsert must resolve against the declared key, got: {rows:?}"
    );
    assert_eq!(
        rows[0][0], "7",
        "expected the EXCLUDED value, got: {:?}",
        rows[0]
    );
}

// ── `ON CONFLICT` target validation, exhaustive per engine ──────────────────

/// Refuse `sql` and return its SQLSTATE.
async fn refused_sqlstate(server: &TestServer, sql: &str) -> String {
    match server.client.simple_query(sql).await {
        Ok(_) => panic!("expected the statement to be refused: {sql}"),
        Err(e) => e
            .as_db_error()
            .unwrap_or_else(|| panic!("expected DbError for: {sql}"))
            .code()
            .code()
            .to_string(),
    }
}

/// Execute `ddl` then seed one row via `seed`.
async fn setup(server: &TestServer, ddl: &str, seed: &str) {
    server.exec(ddl).await.unwrap();
    server.exec(seed).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_no_declared_key_on_conflict_targets() {
    let server = TestServer::start().await;
    setup(
        &server,
        "CREATE COLLECTION m_nokey (v INT) WITH (engine='columnar')",
        "INSERT INTO m_nokey (v) VALUES (1)",
    )
    .await;

    server
        .exec("INSERT INTO m_nokey (v) VALUES (2) ON CONFLICT (id) DO NOTHING")
        .await
        .unwrap();
    server
        .exec("INSERT INTO m_nokey (v) VALUES (3) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v")
        .await
        .unwrap();
    assert_eq!(
        server
            .query_text("SELECT v FROM m_nokey")
            .await
            .unwrap()
            .len(),
        3
    );

    for bad in [
        "INSERT INTO m_nokey (v) VALUES (4) ON CONFLICT (v) DO NOTHING",
        "INSERT INTO m_nokey (v) VALUES (4) ON CONFLICT (v) DO UPDATE SET v = EXCLUDED.v",
    ] {
        assert_eq!(refused_sqlstate(&server, bad).await, "0A000", "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_declared_non_id_primary_key_on_conflict_do_nothing_and_refusals() {
    let server = TestServer::start().await;
    setup(
        &server,
        "CREATE COLLECTION metrics_dn (sku TEXT PRIMARY KEY, value FLOAT) WITH (engine='columnar')",
        "INSERT INTO metrics_dn (sku, value) VALUES ('a', 1.0)",
    )
    .await;

    server
        .exec(
            "INSERT INTO metrics_dn (sku, value) VALUES ('a', 999.0) ON CONFLICT (sku) DO NOTHING",
        )
        .await
        .unwrap();
    let rows = server
        .query_rows("SELECT value FROM metrics_dn WHERE sku = 'a'")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["1".to_string()]]);

    for bad in [
        "INSERT INTO metrics_dn (sku, value) VALUES ('a', 2.0) ON CONFLICT (value) DO NOTHING",
        "INSERT INTO metrics_dn (sku, value) VALUES ('a', 2.0) ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value",
        "INSERT INTO metrics_dn (sku, value) VALUES ('a', 2.0) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO metrics_dn (sku, value) VALUES ('a', 2.0) ON CONFLICT ON CONSTRAINT metrics_dn_pk DO UPDATE SET value = EXCLUDED.value",
    ] {
        assert_eq!(refused_sqlstate(&server, bad).await, "0A000", "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_declared_non_id_primary_key_on_conflict_targets() {
    let server = TestServer::start().await;
    setup(
        &server,
        "CREATE COLLECTION places_oc (code TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, label TEXT) WITH (engine='spatial')",
        "INSERT INTO places_oc (code, geom, label) VALUES ('p1', ST_Point(0.0, 0.0), 'origin')",
    )
    .await;

    server
        .exec("INSERT INTO places_oc (code, geom, label) VALUES ('p1', ST_Point(1.0, 1.0), 'moved') ON CONFLICT (code) DO NOTHING")
        .await
        .unwrap();
    let rows = server
        .query_rows("SELECT label FROM places_oc WHERE code = 'p1'")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["origin".to_string()]]);

    for bad in [
        "INSERT INTO places_oc (code, geom, label) VALUES ('p1', ST_Point(1.0, 1.0), 'moved') ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label",
        "INSERT INTO places_oc (code, geom, label) VALUES ('p1', ST_Point(1.0, 1.0), 'moved') ON CONFLICT (label) DO NOTHING",
    ] {
        assert_eq!(refused_sqlstate(&server, bad).await, "0A000", "{bad}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_composite_primary_key_on_conflict_targets() {
    let server = TestServer::start().await;
    setup(
        &server,
        "CREATE COLLECTION comp_oc (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) WITH (engine='columnar')",
        "INSERT INTO comp_oc (region, id, x) VALUES ('eu', 1, 10)",
    )
    .await;

    server
        .exec("INSERT INTO comp_oc (region, id, x) VALUES ('eu', 1, 99) ON CONFLICT (region, id) DO NOTHING")
        .await
        .unwrap();
    let rows = server
        .query_rows("SELECT x FROM comp_oc WHERE region = 'eu' AND id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["10".to_string()]]);

    server
        .exec("INSERT INTO comp_oc (region, id, x) VALUES ('eu', 1, 42) ON CONFLICT (id, region) DO UPDATE SET x = EXCLUDED.x")
        .await
        .unwrap();
    let rows = server
        .query_rows("SELECT x FROM comp_oc WHERE region = 'eu' AND id = 1")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["42".to_string()]]);

    for bad in [
        "INSERT INTO comp_oc (region, id, x) VALUES ('eu', 1, 99) ON CONFLICT (id) DO UPDATE SET x = EXCLUDED.x",
        "INSERT INTO comp_oc (region, id, x) VALUES ('eu', 1, 99) ON CONFLICT (region) DO NOTHING",
    ] {
        assert_eq!(refused_sqlstate(&server, bad).await, "0A000", "{bad}");
    }
}
