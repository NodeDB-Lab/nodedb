// SPDX-License-Identifier: BUSL-1.1

//! Pins the columns Origin returns over pgwire for a `bitemporal=true`
//! columnar collection and a `bitemporal=true` timeseries collection.
//!
//! The reserved `_ts_system`, `_ts_valid_from`, `_ts_valid_until` columns are
//! stored columns. A `SELECT *` returns them beside the declared columns. A
//! named projection returns only the named columns.

use std::collections::{BTreeSet, HashMap};

use crate::harness::TestServer;

type Row = HashMap<String, String>;

const UNBOUNDED_FROM: &str = "-9223372036854775808";
const UNBOUNDED_UNTIL: &str = "9223372036854775807";

fn names(row: &Row) -> BTreeSet<&str> {
    row.keys().map(String::as_str).collect()
}

fn set(of: &[&'static str]) -> BTreeSet<&'static str> {
    of.iter().copied().collect()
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

/// Every row of a `SELECT *` carries the same column set.
fn assert_column_set(rows: &[Row], expected: &BTreeSet<&str>, context: &str) {
    assert_eq!(rows.len(), 2, "{context}: expected two rows, got {rows:?}");
    for row in rows {
        assert_eq!(&names(row), expected, "{context}: column set of {row:?}");
    }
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

    // Rests on `row_to_projected_value` (an empty projection keeps every
    // stored column), `derive_columns` (hides only the `__*_ms` strict
    // names, not `_ts_*`) and `prepend_bitemporal_columns` (the triple).
    let expected = set(&["id", "v", "_ts_system", "_ts_valid_from", "_ts_valid_until"]);

    let rows = rows_of(&srv, "SELECT * FROM bt_col").await;
    assert_column_set(&rows, &expected, "SELECT *");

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

    // Unsure: the audit read keeps the same set. It rests on the
    // `all_versions` arm of `row_to_projected_value`, which forces
    // `_ts_system` and still keeps every column for an empty projection.
    // Each row has one version, so two rows return.
    let audit = rows_of(&srv, "SELECT * FROM bt_col AS OF SYSTEM TIME NULL").await;
    assert_column_set(&audit, &expected, "SELECT * AS OF SYSTEM TIME NULL");

    // A named projection is not a star, so the shaper emits the named
    // columns only (`shape_decoded_rows`, the `!s.is_star` arm).
    let named = rows_of(&srv, "SELECT id, v FROM bt_col").await;
    assert_eq!(named.len(), 2, "named projection rows: {named:?}");
    for row in &named {
        assert_eq!(names(row), set(&["id", "v"]), "named projection: {row:?}");
    }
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
    let expected = set(&[
        "ts",
        "host",
        "value",
        "_ts_system",
        "_ts_valid_from",
        "_ts_valid_until",
    ]);

    let rows = rows_of(&srv, "SELECT * FROM bt_ts").await;
    assert_column_set(&rows, &expected, "timeseries SELECT *");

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
