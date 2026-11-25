// SPDX-License-Identifier: BUSL-1.1

//! Pins the columns Origin returns over pgwire for a `bitemporal=true`
//! columnar collection and a `bitemporal=true` timeseries collection.
//!
//! The reserved `_ts_system`, `_ts_valid_from`, `_ts_valid_until` columns are
//! stored columns at positions 0 to 2. A `SELECT *` returns them in that
//! place, then the declared columns in declaration order. A named projection
//! returns only the named columns, in SELECT-list order.

use std::collections::HashMap;

use crate::harness::TestServer;

type Row = HashMap<String, String>;

const UNBOUNDED_FROM: &str = "-9223372036854775808";
const UNBOUNDED_UNTIL: &str = "9223372036854775807";

/// The wire column names of `sql`, in order.
async fn columns_of(srv: &TestServer, sql: &str) -> Vec<String> {
    srv.query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The row whose `key` column holds `value`.
fn row_with<'a>(rows: &'a [Row], key: &str, value: &str) -> &'a Row {
    rows.iter()
        .find(|r| r.get(key).map(String::as_str) == Some(value))
        .unwrap_or_else(|| panic!("no row with {key}={value}: {rows:?}"))
}

async fn rows_of(srv: &TestServer, sql: &str) -> Vec<Row> {
    srv.query_named_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// `sql` returns exactly `expected`, in order, over two rows.
async fn assert_columns(srv: &TestServer, sql: &str, expected: &[&str]) {
    assert_eq!(
        columns_of(srv, sql).await,
        expected,
        "column order of {sql}"
    );
    let rows = rows_of(srv, sql).await;
    assert_eq!(rows.len(), 2, "{sql}: expected two rows, got {rows:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_bitemporal_select_star_returns_the_reserved_columns() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION bt_col (id TEXT PRIMARY KEY, v BIGINT) \
         WITH (engine='columnar', bitemporal=true)",
        "INSERT INTO bt_col (id, v) VALUES ('open', 1)",
        "INSERT INTO bt_col (id, v, _ts_valid_from, _ts_valid_until) \
         VALUES ('bounded', 2, 100, 200)",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Rests on `prepend_bitemporal_columns`, which stores the triple at
    // positions 0 to 2, and `storage_columns_for`, which announces it there.
    let expected = ["_ts_system", "_ts_valid_from", "_ts_valid_until", "id", "v"];
    assert_columns(&srv, "SELECT * FROM bt_col", &expected).await;

    let rows = rows_of(&srv, "SELECT * FROM bt_col").await;

    let open = row_with(&rows, "id", "open");
    assert_eq!(open.get("v").map(String::as_str), Some("1"));
    // Unsure: the default bounds of a row with no valid-time columns. They
    // rest on the `i64::MIN` / `i64::MAX` sentinel docs of
    // `row_to_projected_value` and `RowBounds::valid_from_or_min`. The wire
    // renders a star cell as TEXT (`ShapedRows::text_types` in
    // `response_shape/compose/kernel.rs`), so the decimal digits show.
    assert_eq!(
        open.get("_ts_valid_from").map(String::as_str),
        Some(UNBOUNDED_FROM),
        "row without bounds: {open:?}"
    );
    assert_eq!(
        open.get("_ts_valid_until").map(String::as_str),
        Some(UNBOUNDED_UNTIL),
        "row without bounds: {open:?}"
    );
    // Unsure: the exact value. `render_system_ms` renders the stored
    // ordinal as epoch milliseconds, so the text parses as a positive i64.
    let system_ms: i64 = open
        .get("_ts_system")
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(|| panic!("_ts_system is an integer: {open:?}"));
    assert!(system_ms > 0, "_ts_system is epoch ms: {open:?}");

    let bounded = row_with(&rows, "id", "bounded");
    assert_eq!(bounded.get("v").map(String::as_str), Some("2"));
    assert_eq!(
        bounded.get("_ts_valid_from").map(String::as_str),
        Some("100"),
        "{bounded:?}"
    );
    assert_eq!(
        bounded.get("_ts_valid_until").map(String::as_str),
        Some("200"),
        "{bounded:?}"
    );

    // Unsure: the audit read keeps the same columns. It rests on the
    // `all_versions` arm of `row_to_projected_value`, which forces
    // `_ts_system` and still keeps every column for an empty projection.
    // Each row has one version, so two rows return.
    assert_columns(
        &srv,
        "SELECT * FROM bt_col AS OF SYSTEM TIME NULL",
        &expected,
    )
    .await;

    // A named projection is not a star, so the shaper emits the named
    // columns only, in SELECT-list order.
    assert_columns(&srv, "SELECT v, id FROM bt_col", &["v", "id"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_bitemporal_select_star_returns_the_reserved_columns() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION bt_ts (ts BIGINT TIME_KEY, host TEXT, value FLOAT) \
         WITH (engine='timeseries', bitemporal=true)",
        "INSERT INTO bt_ts (ts, host, value) VALUES (1000, 'open', 1.5)",
        "INSERT INTO bt_ts (ts, host, value, _ts_valid_from, _ts_valid_until) \
         VALUES (2000, 'bounded', 2.5, 100, 200)",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Rests on `render_system_time` (`raw_scan/row_emit.rs`): a row that
    // carries `_ts_valid_from` keeps `_ts_system` as milliseconds and drops
    // only `_ts_series`. Unsure whether the star scan sends an empty
    // projection to the raw scan.
    let expected = [
        "_ts_system",
        "_ts_valid_from",
        "_ts_valid_until",
        "ts",
        "host",
        "value",
    ];
    assert_columns(&srv, "SELECT * FROM bt_ts", &expected).await;

    let rows = rows_of(&srv, "SELECT * FROM bt_ts").await;

    let open = row_with(&rows, "host", "open");
    // Unsure: the default bounds of a timeseries row with no valid-time
    // columns. No code read here fills them, so the sentinel expectation
    // follows the columnar convention (`RowBounds` in `ingest_valid_time.rs`).
    assert_eq!(
        open.get("_ts_valid_from").map(String::as_str),
        Some(UNBOUNDED_FROM),
        "row without bounds: {open:?}"
    );
    assert_eq!(
        open.get("_ts_valid_until").map(String::as_str),
        Some(UNBOUNDED_UNTIL),
        "row without bounds: {open:?}"
    );

    let bounded = row_with(&rows, "host", "bounded");
    assert_eq!(
        bounded.get("_ts_valid_from").map(String::as_str),
        Some("100"),
        "{bounded:?}"
    );
    assert_eq!(
        bounded.get("_ts_valid_until").map(String::as_str),
        Some("200"),
        "{bounded:?}"
    );
}
