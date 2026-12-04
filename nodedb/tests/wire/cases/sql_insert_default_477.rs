// SPDX-License-Identifier: BUSL-1.1

//! Wire tests for GitHub issue #477: `DEFAULT` keyword in DML across all
//! engines, insert shapes, `ON CONFLICT DO UPDATE`, `UPDATE ... SET`, extended
//! query protocol, and HTTP `/v1/query`.

use crate::harness::TestServer;

const ALL_ROW_ENGINES: &[(&str, &str)] = &[
    ("strict", " WITH (engine='document_strict')"),
    ("schemaless", ""),
    ("columnar", " WITH (engine='columnar')"),
    ("kv", " WITH (engine='kv')"),
];

async fn sqlstate_of(server: &TestServer, sql: &str) -> Option<String> {
    match server.client.simple_query(sql).await {
        Ok(_) => None,
        Err(e) => Some(
            e.as_db_error()
                .unwrap_or_else(|| panic!("expected DbError for `{sql}`, got: {e}"))
                .code()
                .code()
                .to_string(),
        ),
    }
}

/// Issue #477 reproducer plus multi-row, mixed `DEFAULT` + explicit, `SERIAL`,
/// literal/expr defaults, nullable `DEFAULT` -> NULL, and `NOT NULL` refusal
/// across `document_strict`, `document`, `columnar`, and `kv`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_values_default_keyword_across_engines() {
    let server = TestServer::start().await;

    for (tag, with_clause) in ALL_ROW_ENGINES {
        let tbl = format!("def477_{tag}");
        server
            .exec(&format!(
                "CREATE TABLE {tbl} (\
                    id SERIAL PRIMARY KEY, \
                    age INT, \
                    status TEXT DEFAULT 'active', \
                    created_at TIMESTAMP DEFAULT now(), \
                    note TEXT\
                 ){with_clause}"
            ))
            .await
            .unwrap_or_else(|e| panic!("create {tbl}: {e}"));

        // Single row: Drizzle ORM style `VALUES (default, ...)` + mixed DEFAULTs.
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, age, status, created_at, note) \
                 VALUES (default, 40, DEFAULT, default, DEFAULT)"
            ))
            .await
            .unwrap_or_else(|e| panic!("single default insert {tbl}: {e}"));

        // Multi-row both DEFAULTs, advancing SERIAL sequence per row.
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, age) VALUES (DEFAULT, 10), (DEFAULT, 20)"
            ))
            .await
            .unwrap_or_else(|e| panic!("multi default insert {tbl}: {e}"));

        // Mixed row: explicit `99` must not advance sequence; next DEFAULT advances to 4.
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, age) VALUES (99, 30), (DEFAULT, 50)"
            ))
            .await
            .unwrap_or_else(|e| panic!("mixed default insert {tbl}: {e}"));

        let rows = server
            .query_named_rows(&format!(
                "SELECT id, age, status, created_at, note FROM {tbl} ORDER BY id"
            ))
            .await
            .unwrap_or_else(|e| panic!("select {tbl}: {e}"));
        assert_eq!(rows.len(), 5, "{tbl}: expected 5 rows, got {rows:?}");

        let ids: Vec<&str> = rows.iter().map(|r| r["id"].as_str()).collect();
        assert_eq!(ids, vec!["1", "2", "3", "4", "99"], "{tbl}: ids {rows:?}");
        let ages: Vec<&str> = rows.iter().map(|r| r["age"].as_str()).collect();
        assert_eq!(
            ages,
            vec!["40", "10", "20", "50", "30"],
            "{tbl}: ages {rows:?}"
        );

        assert_eq!(rows[0]["status"], "active", "{tbl}: explicit default");
        assert!(
            !rows[0]["created_at"].trim().is_empty(),
            "{tbl}: now() default must populate created_at: {:?}",
            rows[0]
        );
        assert_eq!(
            rows[0]["note"], "",
            "{tbl}: nullable column without default must become NULL: {:?}",
            rows[0]
        );
    }
}

/// Positional `INSERT INTO t VALUES (DEFAULT, ...)` and `INSERT INTO t DEFAULT VALUES`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn positional_insert_and_default_values_across_engines() {
    let server = TestServer::start().await;

    for (tag, with_clause) in [
        ("strict", " WITH (engine='document_strict')"),
        ("schemaless", ""),
        ("columnar", " WITH (engine='columnar')"),
    ] {
        let tbl = format!("pos477_{tag}");
        server
            .exec(&format!(
                "CREATE TABLE {tbl} (\
                    id SERIAL PRIMARY KEY, \
                    age INT DEFAULT 18, \
                    tag TEXT\
                 ){with_clause}"
            ))
            .await
            .unwrap_or_else(|e| panic!("create {tbl}: {e}"));

        server
            .exec(&format!("INSERT INTO {tbl} VALUES (DEFAULT, 40, DEFAULT)"))
            .await
            .unwrap_or_else(|e| panic!("positional default insert {tbl}: {e}"));

        server
            .exec(&format!("INSERT INTO {tbl} DEFAULT VALUES"))
            .await
            .unwrap_or_else(|e| panic!("DEFAULT VALUES {tbl}: {e}"));

        let rows = server
            .query_named_rows(&format!("SELECT id, age, tag FROM {tbl} ORDER BY id"))
            .await
            .unwrap_or_else(|e| panic!("select {tbl}: {e}"));
        assert_eq!(rows.len(), 2, "{tbl}: {rows:?}");
        assert_eq!(
            (rows[0]["id"].as_str(), rows[0]["age"].as_str()),
            ("1", "40")
        );
        assert_eq!(rows[0]["tag"], "", "{tbl}: tag should be NULL");
        assert_eq!(
            (rows[1]["id"].as_str(), rows[1]["age"].as_str()),
            ("2", "18")
        );
    }

    // KV engine supports `DEFAULT VALUES` when primary key carries a DEFAULT.
    server
        .exec(
            "CREATE TABLE pos477_kv (id SERIAL PRIMARY KEY, age INT DEFAULT 25) WITH (engine='kv')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO pos477_kv DEFAULT VALUES")
        .await
        .unwrap();
    let kv_rows = server
        .query_named_rows("SELECT id, age FROM pos477_kv")
        .await
        .unwrap();
    assert_eq!(kv_rows.len(), 1);
    assert_eq!(kv_rows[0]["id"], "1");
    assert_eq!(kv_rows[0]["age"], "25");
}

/// `NOT NULL` columns without a `DEFAULT` reject `DEFAULT` (and omissions)
/// with SQLSTATE `23502` on every engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_null_without_default_refuses_default_with_23502() {
    let server = TestServer::start().await;

    for (tag, with_clause) in ALL_ROW_ENGINES {
        let tbl = format!("nn477_{tag}");
        server
            .exec(&format!(
                "CREATE TABLE {tbl} (\
                    id INT PRIMARY KEY, \
                    required_num INT NOT NULL, \
                    opt_num INT\
                 ){with_clause}"
            ))
            .await
            .unwrap_or_else(|e| panic!("create {tbl}: {e}"));

        let st = sqlstate_of(
            &server,
            &format!("INSERT INTO {tbl} (id, required_num, opt_num) VALUES (1, DEFAULT, DEFAULT)"),
        )
        .await;
        assert_eq!(
            st.as_deref(),
            Some("23502"),
            "{tbl}: NOT NULL must fail with 23502"
        );

        // Primary key without DEFAULT also rejects DEFAULT with 23502.
        let pk_st = sqlstate_of(
            &server,
            &format!("INSERT INTO {tbl} (id, required_num) VALUES (DEFAULT, 7)"),
        )
        .await;
        assert_eq!(pk_st.as_deref(), Some("23502"), "{tbl}: PK without default");

        // Explicit valid NOT NULL succeeds even with nullable column as DEFAULT.
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, required_num, opt_num) VALUES (1, 7, DEFAULT)"
            ))
            .await
            .unwrap_or_else(|e| panic!("valid insert {tbl}: {e}"));
    }
}

/// Timeseries engine: single, multi-row, positional, literal/expr defaults, and
/// `NOT NULL` refusal for `DEFAULT` without a declared default.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_insert_default_and_not_null() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE TABLE ts477 (\
                ts TIMESTAMP TIME_KEY, \
                val DOUBLE DEFAULT 0.5, \
                tag TEXT DEFAULT 'sensor', \
                req INT NOT NULL, \
                opt TEXT\
             ) WITH (engine='timeseries')",
        )
        .await
        .unwrap();

    server
        .exec(
            "INSERT INTO ts477 (ts, val, tag, req, opt) \
             VALUES ('2025-01-01T00:00:00Z', DEFAULT, DEFAULT, 10, DEFAULT), \
                    ('2025-01-01T00:00:01Z', 2.5, 'custom', 20, 'ok')",
        )
        .await
        .unwrap();

    // Positional insert on timeseries.
    server
        .exec("INSERT INTO ts477 VALUES ('2025-01-01T00:00:02Z', DEFAULT, DEFAULT, 30, DEFAULT)")
        .await
        .unwrap();

    let rows = server
        .query_named_rows("SELECT val, tag, req, opt FROM ts477 ORDER BY req")
        .await
        .unwrap();
    assert_eq!(rows.len(), 3, "timeseries rows: {rows:?}");
    assert_eq!(rows[0]["val"], "0.5");
    assert_eq!(rows[0]["tag"], "sensor");
    assert_eq!(rows[0]["opt"], "");
    assert_eq!(rows[1]["val"], "2.5");
    assert_eq!(rows[2]["val"], "0.5");

    let err_state = sqlstate_of(
        &server,
        "INSERT INTO ts477 (ts, val, req) VALUES ('2025-01-01T00:00:03Z', DEFAULT, DEFAULT)",
    )
    .await;
    assert_eq!(err_state.as_deref(), Some("23502"));
}

/// `INSERT ... ON CONFLICT ... DO UPDATE SET col = DEFAULT` and
/// `UPDATE t SET col = DEFAULT` across `document_strict`, `document`,
/// `columnar`, and `kv`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_conflict_do_update_and_update_set_default_across_engines() {
    let server = TestServer::start().await;

    for (tag, with_clause) in ALL_ROW_ENGINES {
        let tbl = format!("upd477_{tag}");
        server
            .exec(&format!(
                "CREATE TABLE {tbl} (\
                    id INT PRIMARY KEY, \
                    status TEXT DEFAULT 'reset', \
                    note TEXT, \
                    req INT NOT NULL\
                 ){with_clause}"
            ))
            .await
            .unwrap_or_else(|e| panic!("create {tbl}: {e}"));

        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, status, note, req) VALUES (1, 'custom', 'hi', 5)"
            ))
            .await
            .unwrap();

        // Conflict resets `status` to declared default `'reset'` and `note` to NULL.
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, status, note, req) VALUES (1, 'ignored', 'ignored', 5) \
                 ON CONFLICT (id) DO UPDATE SET status = DEFAULT, note = DEFAULT"
            ))
            .await
            .unwrap_or_else(|e| panic!("on conflict do update {tbl}: {e}"));

        let rows = server
            .query_named_rows(&format!("SELECT status, note FROM {tbl} WHERE id = 1"))
            .await
            .unwrap();
        assert_eq!(rows[0]["status"], "reset", "{tbl}: DO UPDATE DEFAULT");
        assert_eq!(
            rows[0]["note"], "",
            "{tbl}: DO UPDATE nullable DEFAULT -> NULL"
        );

        // Regular UPDATE resets a modified value back to DEFAULT, or sets nullable to NULL.
        server
            .exec(&format!(
                "UPDATE {tbl} SET status = 'dirty', note = 'keep' WHERE id = 1"
            ))
            .await
            .unwrap();
        server
            .exec(&format!(
                "UPDATE {tbl} SET status = DEFAULT, note = DEFAULT WHERE id = 1"
            ))
            .await
            .unwrap_or_else(|e| panic!("UPDATE SET DEFAULT {tbl}: {e}"));

        let updated = server
            .query_named_rows(&format!("SELECT status, note FROM {tbl} WHERE id = 1"))
            .await
            .unwrap();
        assert_eq!(updated[0]["status"], "reset", "{tbl}: UPDATE DEFAULT");
        assert_eq!(
            updated[0]["note"], "",
            "{tbl}: UPDATE nullable DEFAULT -> NULL"
        );

        // Updating a NOT NULL column without default to DEFAULT raises 23502.
        let upd_err = sqlstate_of(
            &server,
            &format!("UPDATE {tbl} SET req = DEFAULT WHERE id = 1"),
        )
        .await;
        assert_eq!(
            upd_err.as_deref(),
            Some("23502"),
            "{tbl}: UPDATE NOT NULL to DEFAULT"
        );
    }
}

/// pgwire extended query: prepared `INSERT INTO p2 (id, age) VALUES (default, $1)`
/// must not advance the sequence on `Parse`/`Describe`, and must advance per
/// `Execute` across all bound executions. Also verify quoted `"default"` is
/// never mistaken for the `DEFAULT` keyword.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pgwire_extended_query_and_quoted_identifier_guard() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE TABLE p2 (id SERIAL PRIMARY KEY, age INTEGER) WITH (engine='document_strict')",
        )
        .await
        .unwrap();

    let stmt = server
        .client
        .prepare("INSERT INTO p2 (id, age) VALUES (default, $1) RETURNING id, age")
        .await
        .expect("prepare INSERT with default and $1");

    // Sequence must remain untouched after Parse/Describe.
    let before = server.query_text("SELECT currval('p2_id_seq')").await;
    assert!(
        before.is_err(),
        "Parse must not advance p2_id_seq, got: {before:?}"
    );

    let r1 = server.client.query_one(&stmt, &[&40i32]).await.unwrap();
    let r2 = server.client.query_one(&stmt, &[&41i32]).await.unwrap();
    assert_eq!((r1.get::<_, i32>(0), r1.get::<_, i32>(1)), (1, 40));
    assert_eq!((r2.get::<_, i32>(0), r2.get::<_, i32>(1)), (2, 41));

    // Double-quoted `"default"` is an identifier expression, not the DEFAULT keyword.
    let quoted_err = server
        .client
        .simple_query(r#"INSERT INTO p2 (id, age) VALUES ("default", 40)"#)
        .await;
    assert!(
        quoted_err.is_err(),
        "quoted \"default\" must not act as DEFAULT keyword"
    );
}

/// HTTP `/v1/query` endpoint handles `INSERT ... VALUES (default, ...)`,
/// multi-row `DEFAULT`, `UPDATE ... SET ... = DEFAULT`, and `UPSERT INTO ... VALUES (default, ...)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_query_handles_insert_and_update_default() {
    let server = TestServer::start().await;

    server
        .http_exec(
            "CREATE TABLE http477 (\
                id SERIAL PRIMARY KEY, \
                age INT, \
                status TEXT DEFAULT 'new'\
             ) WITH (engine='document_strict')",
        )
        .await;

    server
        .http_exec(
            "INSERT INTO http477 (id, age, status) VALUES (default, 40, DEFAULT), (default, 50, 'old')",
        )
        .await;
    server
        .http_exec("UPDATE http477 SET status = DEFAULT WHERE age = 50")
        .await;

    let rows = server
        .query_named_rows("SELECT id, age, status FROM http477 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0]["id"].as_str(),
            rows[0]["age"].as_str(),
            rows[0]["status"].as_str()
        ),
        ("1", "40", "new")
    );
    assert_eq!(
        (
            rows[1]["id"].as_str(),
            rows[1]["age"].as_str(),
            rows[1]["status"].as_str()
        ),
        ("2", "50", "new")
    );

    // Schemaless UPSERT pre-write path (`UPSERT INTO ... VALUES (default, ...)`).
    server
        .http_exec("CREATE TABLE upsert477 (id SERIAL PRIMARY KEY, age INT)")
        .await;
    server
        .http_exec("UPSERT INTO upsert477 (id, age) VALUES (default, 42)")
        .await;
    let urows = server
        .query_named_rows("SELECT id, age FROM upsert477")
        .await
        .unwrap();
    assert_eq!(urows.len(), 1);
    assert_eq!(
        (urows[0]["id"].as_str(), urows[0]["age"].as_str()),
        ("1", "42")
    );
}
