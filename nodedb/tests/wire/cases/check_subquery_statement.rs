// SPDX-License-Identifier: BUSL-1.1

//! A subquery `CHECK` judges a whole statement and fails it at the statement.
//!
//! A write of a checked collection commits as a transaction. A value the
//! commit cannot store answers an error before COMMIT, and the node keeps
//! serving writes. A many-row statement reads the subquery's values once, and
//! reads them again after it writes a collection the subquery reads.

use crate::harness::TestServer;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
}

/// The SQLSTATE `sql` fails with.
async fn refusal(server: &TestServer, sql: &str) -> String {
    let error = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("{sql} must fail"));
    let code = error.code().unwrap_or_else(|| panic!("{sql}: {error:?}"));
    code.code().to_owned()
}

/// The ids of `name`, in order.
async fn ids(server: &TestServer, name: &str) -> Vec<String> {
    let mut rows = server
        .query_text(&format!("SELECT id FROM {name}"))
        .await
        .unwrap_or_else(|e| panic!("read {name}: {e}"));
    rows.sort();
    rows
}

/// A server with `allowed`, whose `q` holds 5 and 6.
async fn fixture() -> TestServer {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION allowed (id TEXT PRIMARY KEY, q INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO allowed (id, q) VALUES ('1', 5), ('2', 6)",
    )
    .await;
    server
}

/// Create `name` with `CHECK (NEW.qty IN (SELECT q FROM allowed))`.
async fn checked(server: &TestServer, name: &str, shape: &str) {
    exec(server, &format!("CREATE COLLECTION {name} {shape}")).await;
    exec(
        server,
        &format!(
            "ALTER COLLECTION {name} ADD CONSTRAINT known_qty \
             CHECK (NEW.qty IN (SELECT q FROM allowed))"
        ),
    )
    .await;
}

/// Wrong value: `0A000` for the valid row. Mutation that turns it red: resolve
/// the ingest at COMMIT without `subquery_checks_judged`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_timeseries_row_is_judged_and_stored() {
    let server = fixture().await;
    checked(
        &server,
        "ts",
        "(ts TIMESTAMP TIME_KEY, id TEXT, qty INT) WITH (engine='timeseries')",
    )
    .await;
    let insert = |id: &str, qty: i64| {
        format!("INSERT INTO ts (ts, id, qty) VALUES ('2026-01-01T00:00:00Z', '{id}', {qty})")
    };
    exec(&server, &insert("a", 5)).await;
    assert_eq!(refusal(&server, &insert("b", 9)).await, "23514");

    exec(&server, "BEGIN").await;
    exec(&server, &insert("c", 6)).await;
    exec(&server, "COMMIT").await;

    exec(&server, "BEGIN").await;
    assert_eq!(refusal(&server, &insert("d", 9)).await, "23514");
    exec(&server, "ROLLBACK").await;
    assert_eq!(ids(&server, "ts").await, ["a", "c"]);
}

/// Wrong value: `57014` at the deadline, and a node that serves no later
/// write. Mutation that turns it red: `check_installable_rows` without the
/// column check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_a_columnar_column_cannot_store_fails_at_the_statement() {
    let server = fixture().await;
    exec(&server, "CREATE COLLECTION other (id TEXT PRIMARY KEY)").await;
    for (column, bad) in [
        ("JSON", "x"),
        ("UUID", "nope"),
        ("ULID", "nope"),
        ("RANGE", "nope"),
    ] {
        let name = format!("c_{}", column.to_lowercase());
        checked(
            &server,
            &name,
            &format!("(id TEXT PRIMARY KEY, qty INT, v {column}) WITH (engine='columnar')"),
        )
        .await;
        let insert = format!("INSERT INTO {name} (id, qty, v) VALUES ('bad', 5, '{bad}')");
        assert_ne!(refusal(&server, &insert).await, "57014", "{insert}");

        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("INSERT INTO other (id) VALUES ('{name}')"),
        )
        .await;
        assert_ne!(refusal(&server, &insert).await, "57014", "{insert}");
        exec(&server, "ROLLBACK").await;

        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('good', 5)"),
        )
        .await;
        assert_eq!(ids(&server, &name).await, ["good"]);
    }
    assert!(ids(&server, "other").await.is_empty());
}

/// Wrong value: the statement succeeds in the block and COMMIT answers
/// `57014`. Mutation that turns it red: drop `check_staged_vectors`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_its_index_refuses_fails_at_the_statement() {
    let server = TestServer::start().await;
    exec(&server, "CREATE COLLECTION other (id TEXT PRIMARY KEY)").await;
    for (name, shape, bad) in [
        ("v_less", "", "[1.0]"),
        (
            "v_col",
            "(id TEXT PRIMARY KEY, emb VECTOR(2)) WITH (engine='columnar')",
            "[1.0, 0.0]",
        ),
        ("v_kv", "(id TEXT PRIMARY KEY) WITH (engine='kv')", "[1.0]"),
    ] {
        let dim = if name == "v_col" { 3 } else { 2 };
        exec(&server, &format!("CREATE COLLECTION {name} {shape}")).await;
        exec(
            &server,
            &format!("CREATE VECTOR INDEX {name}_i ON {name} (emb) METRIC cosine DIM {dim}"),
        )
        .await;
        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("INSERT INTO other (id) VALUES ('{name}')"),
        )
        .await;
        let insert = format!("INSERT INTO {name} (id, emb) VALUES ('bad', {bad})");
        assert_eq!(refusal(&server, &insert).await, "22000", "{insert}");
        exec(&server, "ROLLBACK").await;
        exec(&server, &format!("INSERT INTO {name} (id) VALUES ('good')")).await;
        assert_eq!(ids(&server, name).await, ["good"]);
    }
}

/// Wrong value: `57014`, with one subquery run per row. A later statement
/// must still see a changed source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_many_row_statement_is_judged_whole() {
    let server = fixture().await;
    checked(
        &server,
        "big",
        "(id TEXT PRIMARY KEY, qty INT) WITH (engine='document_strict')",
    )
    .await;
    let rows = |from: usize, last_qty: i64| {
        let mut rows: Vec<String> = (from..from + 499).map(|i| format!("('{i}', 5)")).collect();
        rows.push(format!("('{}', {last_qty})", from + 499));
        format!("INSERT INTO big (id, qty) VALUES {}", rows.join(", "))
    };
    exec(&server, &rows(0, 6)).await;
    assert_eq!(ids(&server, "big").await.len(), 500);
    assert_eq!(refusal(&server, &rows(1000, 7)).await, "23514");
    assert_eq!(ids(&server, "big").await.len(), 500);

    exec(&server, "BEGIN").await;
    exec(&server, "INSERT INTO big (id, qty) VALUES ('b1', 5)").await;
    exec(&server, "INSERT INTO allowed (id, q) VALUES ('3', 7)").await;
    exec(&server, "INSERT INTO big (id, qty) VALUES ('b2', 7)").await;
    exec(&server, "DELETE FROM allowed WHERE id = '3'").await;
    assert_eq!(
        refusal(&server, "INSERT INTO big (id, qty) VALUES ('b3', 7)").await,
        "23514"
    );
    exec(&server, "ROLLBACK").await;
    assert_eq!(ids(&server, "big").await.len(), 500);
}

/// Wrong value: both rows stored. Mutation that turns it red: keep the values
/// across a write to the collection they were read from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_check_on_its_own_collection_sees_the_rows_ahead() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION own (id TEXT PRIMARY KEY, qty INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION own ADD CONSTRAINT fresh_qty \
         CHECK (NEW.qty NOT IN (SELECT qty FROM own))",
    )
    .await;
    exec(
        &server,
        "INSERT INTO own (id, qty) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    assert_eq!(
        refusal(
            &server,
            "INSERT INTO own (id, qty) VALUES ('c', 3), ('d', 3)"
        )
        .await,
        "23514"
    );
    assert_eq!(ids(&server, "own").await, ["a", "b"]);
}

/// Wrong value: `0A000`. Mutation that turns it red: resolve the block's
/// `UPDATE` without marking the subquery checks as judged by the later stage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_update_is_judged_and_stored() {
    let server = fixture().await;
    for (name, shape) in [
        (
            "k_col",
            "(id TEXT PRIMARY KEY, qty INT) WITH (engine='columnar')",
        ),
        (
            "k_spa",
            "(id TEXT PRIMARY KEY, qty INT, g GEOMETRY SPATIAL_INDEX) WITH (engine='spatial')",
        ),
    ] {
        checked(&server, name, shape).await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('a', 5)"),
        )
        .await;
        exec(
            &server,
            &format!("UPDATE {name} SET id = 'b', qty = 6 WHERE id = 'a'"),
        )
        .await;
        assert_eq!(ids(&server, name).await, ["b"]);
        let bad = format!("UPDATE {name} SET id = 'c', qty = 9 WHERE id = 'b'");
        assert_eq!(refusal(&server, &bad).await, "23514");
        assert_eq!(ids(&server, name).await, ["b"]);
    }
}
