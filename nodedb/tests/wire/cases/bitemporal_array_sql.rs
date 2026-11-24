// SPDX-License-Identifier: BUSL-1.1

//! End-to-end SQL tests for bitemporal array reads via pgwire.
//!
//! Exercises the `AS OF SYSTEM TIME <ms>` and `AS OF VALID TIME <ms>`
//! qualifiers on `ARRAY_SLICE` and `ARRAY_AGG` queries.

use crate::harness::TestServer;

/// The requested attribute values of one ARRAY_SLICE row.
///
/// A slice row holds one column per dim and one per requested attr, each
/// named after it. Every requested attr must be present as its own column.
fn parse_attrs(
    row: &std::collections::HashMap<String, String>,
    requested: &[&str],
) -> Vec<serde_json::Value> {
    requested
        .iter()
        .map(|name| {
            let cell = row
                .get(*name)
                .unwrap_or_else(|| panic!("missing attr column '{name}' in {row:?}"));
            serde_json::from_str(cell)
                .unwrap_or_else(|e| panic!("attr '{name}' is not a number: {cell}: {e}"))
        })
        .collect()
}

/// Helper: create a 1-dim array named `bt` with a single INT64 attr `v`.
async fn create_bt(srv: &TestServer) {
    srv.exec(
        "CREATE ARRAY bt \
         DIMS (x INT64 [0..15]) \
         ATTRS (v INT64) \
         TILE_EXTENTS (16) \
         CELL_ORDER ROW_MAJOR",
    )
    .await
    .expect("CREATE ARRAY bt");
}

/// Helper: create a 1-dim array named `vt` with a single INT64 attr `v`.
async fn create_vt(srv: &TestServer) {
    srv.exec(
        "CREATE ARRAY vt \
         DIMS (t INT64 [0..100]) \
         ATTRS (v INT64) \
         TILE_EXTENTS (101) \
         CELL_ORDER ROW_MAJOR",
    )
    .await
    .expect("CREATE ARRAY vt");
}

/// Without any AS OF clause, a plain SELECT returns the most recent version
/// of each cell.
#[tokio::test]
async fn select_from_array_no_as_of_returns_live_state() {
    let srv = TestServer::start().await;
    create_bt(&srv).await;

    // Write v1 = 10.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (10)")
        .await
        .expect("insert v1");

    // Flush so the segment is visible to the reader.
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v1");

    // Small sleep so v2's system_from_ms is strictly greater than v1's.
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    // Write v2 = 99.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (99)")
        .await
        .expect("insert v2");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v2");

    // Plain SELECT — no AS OF — must return v2.
    let rows = srv
        .query_named_rows("SELECT * FROM ARRAY_SLICE('bt', '{x: [0, 0]}', ['v'], 10)")
        .await
        .expect("ARRAY_SLICE live");

    assert_eq!(rows.len(), 1, "expected one cell; got {rows:?}");
    let attrs = parse_attrs(&rows[0], &["v"]);
    assert_eq!(
        attrs[0].as_i64(),
        Some(99),
        "live state must be v2=99, got attrs: {attrs:?}"
    );
}

/// With `AS OF SYSTEM TIME <ts_between>` where ts_between is captured after
/// v1 is written but before v2, the query must return v1.
#[tokio::test]
async fn select_from_array_as_of_system_time_returns_old_version() {
    let srv = TestServer::start().await;
    create_bt(&srv).await;

    // Write v1 = 10.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (10)")
        .await
        .expect("insert v1");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v1");

    // Capture the "between" timestamp: after v1, before v2.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let ts_between = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time before epoch")
        .as_millis() as i64;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Write v2 = 99.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (99)")
        .await
        .expect("insert v2");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v2");

    // AS OF SYSTEM TIME ts_between — must return v1.
    let sql = format!(
        "SELECT * FROM ARRAY_SLICE('bt', '{{x: [0, 0]}}', ['v'], 10) AS OF SYSTEM TIME {ts_between}",
    );
    let rows = srv
        .query_named_rows(&sql)
        .await
        .expect("ARRAY_SLICE AS OF SYSTEM TIME");

    assert_eq!(rows.len(), 1, "expected one cell at AS OF; got {rows:?}");
    let attrs = parse_attrs(&rows[0], &["v"]);
    assert_eq!(
        attrs[0].as_i64(),
        Some(10),
        "AS OF SYSTEM TIME must return v1=10, got attrs: {attrs:?}"
    );
}

/// The `v` values an `ARRAY_SLICE` of `vt` returns `AS OF VALID TIME at`,
/// sorted.
async fn vt_values_valid_at(srv: &TestServer, at: &str) -> Vec<i64> {
    let sql = format!(
        "SELECT * FROM ARRAY_SLICE('vt', '{{t: [0, 100]}}', ['v'], 100) AS OF VALID TIME {at}"
    );
    let rows = srv
        .query_named_rows(&sql)
        .await
        .expect("ARRAY_SLICE AS OF VALID TIME");
    let mut values: Vec<i64> = rows
        .iter()
        .map(|row| {
            parse_attrs(row, &["v"])[0]
                .as_i64()
                .unwrap_or_else(|| panic!("v is not an integer: {row:?}"))
        })
        .collect();
    values.sort_unstable();
    values
}

/// With `AS OF VALID TIME <ms>`, only cells whose valid interval contains that
/// instant are returned. Each insert sets its interval with the
/// `VALID_TIME <from> UNTIL <until>` tail.
///
/// Write layout:
/// - Cell at t=10: valid [1000, 2000)
/// - Cell at t=20: valid from 2024-01-01 to 2024-01-02, in ISO-8601 form
///
/// A read inside one interval returns only that cell. `UNTIL` is exclusive.
#[tokio::test]
async fn select_from_array_as_of_valid_time_filters_correctly() {
    let srv = TestServer::start().await;
    create_vt(&srv).await;

    srv.exec("INSERT INTO ARRAY vt COORDS (10) VALUES (100) VALID_TIME 1000 UNTIL 2000")
        .await
        .expect("insert t=10");
    srv.exec(
        "INSERT INTO ARRAY vt COORDS (20) VALUES (200) \
         VALID_TIME '2024-01-01T00:00:00Z' UNTIL TIMESTAMP '2024-01-02T00:00:00Z'",
    )
    .await
    .expect("insert t=20");
    srv.exec("SELECT ARRAY_FLUSH('vt')").await.expect("flush");

    assert_eq!(vt_values_valid_at(&srv, "1500").await, vec![100]);
    assert_eq!(vt_values_valid_at(&srv, "999").await, Vec::<i64>::new());
    assert_eq!(
        vt_values_valid_at(&srv, "2000").await,
        Vec::<i64>::new(),
        "UNTIL is exclusive"
    );
    assert_eq!(
        vt_values_valid_at(&srv, "'2024-01-01T12:00:00Z'").await,
        vec![200]
    );
    assert_eq!(
        vt_values_valid_at(&srv, "'2024-01-02T00:00:00Z'").await,
        Vec::<i64>::new()
    );
}

/// An insert with no `VALID_TIME` tail is valid for all time, so a read
/// `AS OF VALID TIME` at an instant long before the insert returns it.
#[tokio::test]
async fn an_insert_without_a_tail_is_valid_for_all_time() {
    let srv = TestServer::start().await;
    create_vt(&srv).await;

    srv.exec("INSERT INTO ARRAY vt COORDS (10) VALUES (100)")
        .await
        .expect("insert t=10");
    srv.exec("SELECT ARRAY_FLUSH('vt')").await.expect("flush");

    assert_eq!(vt_values_valid_at(&srv, "0").await, vec![100]);
    assert_eq!(vt_values_valid_at(&srv, "NOW()").await, vec![100]);
}

/// The tail refuses `UNTIL` without `VALID_TIME`, an empty interval, and a
/// value that is not a time.
#[tokio::test]
async fn a_malformed_valid_time_tail_is_refused() {
    let srv = TestServer::start().await;
    create_vt(&srv).await;
    for (tail, expected) in [
        ("UNTIL 5", "UNTIL needs VALID_TIME"),
        ("VALID_TIME 5 UNTIL 5", "UNTIL must be after VALID_TIME"),
        ("VALID_TIME 1.5", "VALID_TIME takes a time"),
        ("VALID_TIME 'soon'", "is not an ISO-8601 instant"),
    ] {
        srv.expect_error(
            &format!("INSERT INTO ARRAY vt COORDS (10) VALUES (100) {tail}"),
            expected,
        )
        .await;
    }
}

/// With both `AS OF SYSTEM TIME` and `AS OF VALID TIME` clauses present,
/// both constraints are applied. The system-time Ceiling resolver selects
/// the version visible at the system timestamp; the valid-time filter then
/// applies within that version set.
#[tokio::test]
async fn select_from_array_as_of_system_and_valid_time_combined() {
    let srv = TestServer::start().await;
    create_bt(&srv).await;

    // Write v1 = 42.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (42)")
        .await
        .expect("insert v1");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v1");

    // Capture the "between" timestamp.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let ts_between = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time before epoch")
        .as_millis() as i64;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    // Write v2 = 77.
    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (77)")
        .await
        .expect("insert v2");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v2");

    // valid_at via NOW() is >= the HLC-stamped valid_from of v1 → v1 qualifies.
    let sql = format!(
        "SELECT * FROM ARRAY_SLICE('bt', '{{x: [0, 0]}}', ['v'], 10) \
         AS OF SYSTEM TIME {ts_between} AS OF VALID TIME NOW()",
    );
    let rows = srv
        .query_named_rows(&sql)
        .await
        .expect("ARRAY_SLICE AS OF SYSTEM TIME + AS OF VALID TIME");

    assert_eq!(rows.len(), 1, "expected one cell; got {rows:?}");
    let attrs = parse_attrs(&rows[0], &["v"]);
    assert_eq!(
        attrs[0].as_i64(),
        Some(42),
        "combined AS OF must return v1=42, got attrs: {attrs:?}"
    );
}

/// The `result` of the first row of an `ARRAY_AGG` query.
async fn agg_result(srv: &TestServer, sql: &str) -> String {
    let rows = srv
        .query_named_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.first()
        .and_then(|row| row.get("result"))
        .cloned()
        .unwrap_or_else(|| panic!("no result row for {sql}: {rows:?}"))
}

/// `ARRAY_AGG` with a box reads the box's cells at the `AS OF SYSTEM TIME`
/// cutoff: the version before the overwrite, and no cell outside the box.
#[tokio::test]
async fn array_agg_box_as_of_system_time_reads_the_old_version() {
    let srv = TestServer::start().await;
    create_bt(&srv).await;

    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (10), COORDS (2) VALUES (5), COORDS (9) VALUES (1000)")
        .await
        .expect("insert v1");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v1");

    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let ts_between = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time before epoch")
        .as_millis() as i64;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    srv.exec("INSERT INTO ARRAY bt COORDS (0) VALUES (99)")
        .await
        .expect("insert v2");
    srv.exec("SELECT ARRAY_FLUSH('bt')")
        .await
        .expect("flush after v2");

    let live = agg_result(
        &srv,
        "SELECT * FROM ARRAY_AGG('bt', 'v', 'sum', NULL, '{x: [0, 3]}')",
    )
    .await;
    assert_eq!(live.parse::<f64>().ok(), Some(104.0), "live sum in the box");

    let old = agg_result(
        &srv,
        &format!(
            "SELECT * FROM ARRAY_AGG('bt', 'v', 'sum', NULL, '{{x: [0, 3]}}') \
             AS OF SYSTEM TIME {ts_between}"
        ),
    )
    .await;
    assert_eq!(old.parse::<f64>().ok(), Some(15.0), "box sum at the cutoff");

    let count = agg_result(
        &srv,
        &format!(
            "SELECT * FROM ARRAY_AGG('bt', 'v', 'count', NULL, '{{x: [0, 3]}}') \
             AS OF SYSTEM TIME {ts_between}"
        ),
    )
    .await;
    assert_eq!(
        count.parse::<f64>().ok(),
        Some(2.0),
        "each cell counts once"
    );
}
