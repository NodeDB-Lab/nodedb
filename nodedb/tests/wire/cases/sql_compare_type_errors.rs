// SPDX-License-Identifier: BUSL-1.1

//! Comparisons typed at plan time, as PostgreSQL types them.
//!
//! An untyped literal against a typed operand reads as that type, and text
//! that spells no value of the type fails the statement: `22P02`, or
//! `22007` for an instant. Two typed operands with no operator between them
//! fail as `42883`. A schemaless field carries no plan-time type, so its
//! comparison passes the planner and filters at run time. A number against
//! an instant column is epoch milliseconds.

use crate::harness::TestServer;

const TYPED: &str = "cte_typed";
const LOOSE: &str = "cte_loose";

async fn exec_all(srv: &TestServer, statements: &[String]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The first column of every row `sql` returns.
async fn keys(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// The SQLSTATE and message `sql` fails with.
async fn failure(srv: &TestServer, sql: &str) -> (String, String) {
    let err = srv
        .client
        .simple_query(sql)
        .await
        .expect_err("statement must fail");
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: no SQLSTATE on {err}"));
    (db.code().code().to_string(), db.message().to_string())
}

/// A strict collection with typed columns and a schemaless one, each with
/// two rows.
async fn seeded() -> TestServer {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            format!(
                "CREATE COLLECTION {TYPED} (id TEXT PRIMARY KEY, n INT, at TIMESTAMP, flag BOOL) \
                 WITH (engine='document_strict')"
            ),
            format!(
                "INSERT INTO {TYPED} (id, n, at, flag) \
                 VALUES ('t1', 5, '2020-03-05 10:00:00', true)"
            ),
            format!(
                "INSERT INTO {TYPED} (id, n, at, flag) \
                 VALUES ('t2', 10, '2020-03-05 11:00:00', false)"
            ),
            format!("CREATE COLLECTION {LOOSE} WITH (engine='document_schemaless')"),
            format!("INSERT INTO {LOOSE} {{ id: 'l1', tag: 'abc', n: 5 }}"),
            format!("INSERT INTO {LOOSE} {{ id: 'l2', tag: 7, n: 'x' }}"),
        ],
    )
    .await;
    srv
}

/// Text that spells no integer is `22P02` against an integer column and
/// against an integer literal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_against_an_integer_is_invalid_text_representation() {
    let srv = seeded().await;
    assert_eq!(
        failure(&srv, &format!("SELECT id FROM {TYPED} WHERE n > 'abc'")).await,
        (
            "22P02".to_string(),
            "invalid input syntax for type integer: \"abc\"".to_string()
        )
    );
    assert_eq!(
        failure(&srv, "SELECT 'abc' > 5").await,
        (
            "22P02".to_string(),
            "invalid input syntax for type integer: \"abc\"".to_string()
        )
    );
    assert_eq!(
        failure(&srv, &format!("SELECT id FROM {TYPED} WHERE n IN (5, 'x')"))
            .await
            .0,
        "22P02"
    );
    assert_eq!(
        keys(
            &srv,
            &format!("SELECT id FROM {TYPED} WHERE n = '10' ORDER BY id")
        )
        .await,
        names(&["t2"])
    );
    assert_eq!(
        srv.query_rows("SELECT '10' > 5").await.expect("folds"),
        vec![names(&["t"])]
    );
}

/// Text that spells no instant is `22007`, the class PostgreSQL gives a
/// timestamp's input syntax error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_against_a_timestamp_is_invalid_datetime_format() {
    let srv = seeded().await;
    let (code, message) = failure(&srv, &format!("SELECT id FROM {TYPED} WHERE at > 'abc'")).await;
    assert_eq!(code, "22007");
    assert!(message.contains("\"abc\""), "{message}");
    assert_eq!(
        keys(
            &srv,
            &format!("SELECT id FROM {TYPED} WHERE at > '2020-03-05 10:30:00' ORDER BY id")
        )
        .await,
        names(&["t2"])
    );
}

/// Two typed operands with no operator between them are `42883`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_operands_of_different_families_are_undefined_operators() {
    let srv = seeded().await;
    for (sql, message) in [
        (
            format!("SELECT id FROM {TYPED} WHERE n = true"),
            "operator does not exist: integer = boolean",
        ),
        (
            format!("SELECT id FROM {TYPED} WHERE flag > 1"),
            "operator does not exist: boolean > integer",
        ),
        (
            "SELECT true > 1".to_string(),
            "operator does not exist: boolean > integer",
        ),
        (
            "SELECT 'abc'::text > 5".to_string(),
            "operator does not exist: text > integer",
        ),
        (
            format!("SELECT id FROM {TYPED} WHERE at = flag"),
            "operator does not exist: timestamp without time zone = boolean",
        ),
    ] {
        assert_eq!(
            failure(&srv, &sql).await,
            ("42883".to_string(), message.to_string()),
            "{sql}"
        );
    }
}

/// A schemaless field carries no plan-time type: its comparison passes the
/// planner and filters at run time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schemaless_field_defers_to_run_time() {
    let srv = seeded().await;
    for (predicate, want) in [
        ("tag = 'abc'", &["l1"][..]),
        ("tag > 'a'", &["l1"][..]),
        ("tag = 7", &["l2"][..]),
        ("n > 'x'", &[][..]),
        ("n = 5", &["l1"][..]),
    ] {
        let sql = format!("SELECT id FROM {LOOSE} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}

/// A number against a timestamp column is epoch milliseconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_number_against_a_timestamp_is_epoch_milliseconds() {
    let srv = seeded().await;
    // `2020-03-05T10:30:00Z` is 1583404200000 ms after the epoch.
    for (predicate, want) in [
        ("at > 1583404200000", &["t2"][..]),
        ("at <= 1583404200000", &["t1"][..]),
        (
            "at BETWEEN 1583402400000 AND 1583406000000",
            &["t1", "t2"][..],
        ),
    ] {
        let sql = format!("SELECT id FROM {TYPED} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }
}

/// Two decimal cells of one value compare equal whatever scale they carry,
/// as in PostgreSQL: `1.5 = 1.50`. A schemaless body stores a decimal typed,
/// so the comparison, the join key, the GROUP BY key and DISTINCT read it as
/// the decimal. A decimal renders with its stored scale.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimals_of_different_scales_are_one_value() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION cte_pair (id TEXT PRIMARY KEY, x DECIMAL, y DECIMAL) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_pair (id, x, y) VALUES ('p1', 1.5, 1.50)".to_string(),
            "INSERT INTO cte_pair (id, x, y) VALUES ('p2', 1.5, 2.00)".to_string(),
            "CREATE COLLECTION cte_tenths (id TEXT PRIMARY KEY, d DECIMAL(10,1)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_tenths (id, d) VALUES ('a1', 1.5)".to_string(),
            "INSERT INTO cte_tenths (id, d) VALUES ('a2', 2.5)".to_string(),
            "CREATE COLLECTION cte_hundredths (id TEXT PRIMARY KEY, d DECIMAL(10,2)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_hundredths (id, d) VALUES ('b1', 1.50)".to_string(),
            "INSERT INTO cte_hundredths (id, d) VALUES ('b2', 3.00)".to_string(),
        ],
    )
    .await;

    for (predicate, want) in [
        ("x = y", &["p1"][..]),
        ("x <> y", &["p2"][..]),
        ("x IS DISTINCT FROM y", &["p2"][..]),
        ("x IN (y)", &["p1"][..]),
        ("x < y", &["p2"][..]),
    ] {
        let sql = format!("SELECT id FROM cte_pair WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&srv, &sql).await, names(want), "{sql}");
    }

    let sql = "SELECT cte_tenths.id, cte_hundredths.id FROM cte_tenths \
               JOIN cte_hundredths ON cte_tenths.d = cte_hundredths.d";
    assert_eq!(
        srv.query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        vec![names(&["a1", "b1"])],
        "{sql}"
    );

    let sql = "SELECT count(*) AS n FROM cte_pair GROUP BY x";
    assert_eq!(keys(&srv, sql).await, names(&["2"]), "{sql}");
    let sql = "SELECT d, count(*) AS n FROM cte_hundredths GROUP BY d ORDER BY d";
    assert_eq!(
        srv.query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        vec![names(&["1.50", "1"]), names(&["3.00", "1"])],
        "{sql}"
    );
    let sql = "SELECT id, d FROM cte_tenths WHERE d = 1.50";
    assert_eq!(
        srv.query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        vec![names(&["a1", "1.5"])],
        "{sql}"
    );
    let sql = "SELECT count(*) AS n FROM cte_pair GROUP BY y ORDER BY n";
    assert_eq!(keys(&srv, sql).await, names(&["1", "1"]), "{sql}");

    exec_all(
        &srv,
        &["INSERT INTO cte_pair (id, x, y) VALUES ('p3', 1.50, 9)".to_string()],
    )
    .await;
    let sql = "SELECT count(*) AS n FROM cte_pair GROUP BY x";
    assert_eq!(keys(&srv, sql).await, names(&["3"]), "{sql}");
    let sql = "SELECT DISTINCT x FROM cte_pair";
    assert_eq!(keys(&srv, sql).await.len(), 1, "{sql}");
}

/// A KV value field of type DECIMAL holds `1.5` and `1.50` as one value: a
/// GROUP BY makes one group of them, and a join on it pairs both rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_decimals_of_different_scales_are_one_value() {
    let srv = TestServer::start().await;
    exec_all(
        &srv,
        &[
            "CREATE COLLECTION cte_kv_amt (k TEXT PRIMARY KEY, amt DECIMAL) WITH (engine='kv')"
                .to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k1', 1.5)".to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k2', 1.50)".to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k3', 2)".to_string(),
            "CREATE COLLECTION cte_kv_rate (id TEXT PRIMARY KEY, amt DECIMAL(10,2)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_kv_rate (id, amt) VALUES ('r1', 1.5)".to_string(),
        ],
    )
    .await;

    let sql = "SELECT count(*) AS n FROM cte_kv_amt GROUP BY amt ORDER BY n";
    assert_eq!(keys(&srv, sql).await, names(&["1", "2"]), "{sql}");

    let sql = "SELECT cte_kv_amt.k, cte_kv_rate.id FROM cte_kv_amt \
               JOIN cte_kv_rate ON cte_kv_amt.amt = cte_kv_rate.amt ORDER BY cte_kv_amt.k";
    assert_eq!(
        srv.query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        vec![names(&["k1", "r1"]), names(&["k2", "r1"])],
        "{sql}"
    );

    let sql = "SELECT k, amt FROM cte_kv_amt WHERE amt = 1.5 ORDER BY k";
    assert_eq!(
        srv.query_rows(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
        vec![names(&["k1", "1.5"]), names(&["k2", "1.50"])],
        "{sql}"
    );
}
