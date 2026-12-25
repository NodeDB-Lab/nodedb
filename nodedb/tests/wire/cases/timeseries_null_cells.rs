// SPDX-License-Identifier: BUSL-1.1

//! A NULL or omitted cell of any timeseries column type is SQL NULL on every
//! read, and a stored zero of that type stays a value.
//!
//! Each case stores four rows per type: the zero of the type (`0`,
//! 1970-01-01, `false`, `''`, the nil UUID, `{}`), an explicit NULL, a value,
//! and an omitted cell. The same reads run over the live memtable, over
//! flushed partitions, after a restart, inside a transaction block, after a
//! restore, and over a continuous aggregate.
//!
//! Mutation for every case: store a NULL number or time cell through
//! `values.push(0)` with no validity flag in `Cells::push`. `IS NULL` then
//! finds no row, `= 0` finds three, and `count(c)` answers 4.

use bytes::Bytes;
use futures::{SinkExt, StreamExt};

use crate::harness::TestServer;

/// `(name, declared type, zero literal, value literal)`.
type Shape = (&'static str, &'static str, &'static str, &'static str);

const SHAPES: &[Shape] = &[
    ("int", "INT", "0", "7"),
    ("bigint", "BIGINT", "0", "7"),
    ("float", "FLOAT", "0", "7.5"),
    (
        "timestamp",
        "TIMESTAMP",
        "'1970-01-01 00:00:00'",
        "'2024-01-01 00:00:00'",
    ),
    (
        "timestamptz",
        "TIMESTAMPTZ",
        "'1970-01-01 00:00:00Z'",
        "'2024-01-01 00:00:00Z'",
    ),
    ("boolean", "BOOLEAN", "false", "true"),
    ("text", "TEXT", "''", "'x'"),
    (
        "uuid",
        "UUID",
        "'00000000-0000-0000-0000-000000000000'",
        "'550e8400-e29b-41d4-a716-446655440000'",
    ),
    ("json", "JSON", "'{}'", "'{\"a\":1}'"),
];

const DECIMAL: Shape = ("decimal", "DECIMAL", "0", "7.5");

type Row = Vec<Option<String>>;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Every row of `sql`, NULL cells as `None`.
async fn rows(server: &TestServer, sql: &str) -> Vec<Row> {
    server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).map(str::to_string))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn some(text: &str) -> Option<String> {
    Some(text.to_string())
}

/// One column of rows holding `cells`.
fn column(cells: &[&str]) -> Vec<Row> {
    cells.iter().map(|cell| vec![some(cell)]).collect()
}

fn name_of(prefix: &str, shape: &Shape) -> String {
    format!("{prefix}_{}", shape.0)
}

/// Rows 1000 (zero), 2000 (NULL), 3000 (value) and 4000 (omitted).
async fn seed(server: &TestServer, prefix: &str, shape: &Shape) {
    let c = name_of(prefix, shape);
    let (_, ty, zero, value) = shape;
    exec(
        server,
        &format!(
            "CREATE COLLECTION {c} (ts BIGINT TIME_KEY, c {ty}, k INT) WITH (engine='timeseries')"
        ),
    )
    .await;
    exec(
        server,
        &format!("INSERT INTO {c} (ts, c, k) VALUES (1000, {zero}, 1), (2000, NULL, 2)"),
    )
    .await;
    exec(
        server,
        &format!("INSERT INTO {c} (ts, c, k) VALUES (3000, {value}, 3)"),
    )
    .await;
    exec(server, &format!("INSERT INTO {c} (ts, k) VALUES (4000, 4)")).await;
}

/// Every read shape over the four rows of [`seed`].
async fn check(server: &TestServer, prefix: &str, shape: &Shape) {
    let c = name_of(prefix, shape);
    let (_, _, zero, value) = shape;

    let cells = rows(server, &format!("SELECT c FROM {c} ORDER BY ts")).await;
    let present: Vec<bool> = cells.iter().map(|row| row[0].is_some()).collect();
    assert_eq!(
        present,
        [true, false, true, false],
        "{c}: a NULL cell reads NULL and a zero reads as a value: {cells:?}"
    );

    for (predicate, want) in [
        ("c IS NULL".to_string(), vec!["2000", "4000"]),
        ("c IS NOT NULL".to_string(), vec!["1000", "3000"]),
        (format!("c = {zero}"), vec!["1000"]),
        (format!("c <> {value}"), vec!["1000"]),
        (format!("NOT (c = {value})"), vec!["1000"]),
        (
            format!("c = {zero} OR c IS NULL"),
            vec!["1000", "2000", "4000"],
        ),
    ] {
        assert_eq!(
            rows(
                server,
                &format!("SELECT ts FROM {c} WHERE {predicate} ORDER BY ts")
            )
            .await,
            column(&want),
            "{c}: WHERE {predicate}"
        );
    }

    assert_eq!(
        rows(server, &format!("SELECT COUNT(*), COUNT(c) FROM {c}")).await,
        vec![vec![some("4"), some("2")]],
        "{c}: count(c) counts present cells"
    );
    assert_eq!(
        rows(
            server,
            &format!("SELECT MIN(c), MAX(c) FROM {c} WHERE k = 2 OR k = 4")
        )
        .await,
        vec![vec![None, None]],
        "{c}: an aggregate over NULL cells alone is NULL"
    );

    let groups = rows(server, &format!("SELECT c, COUNT(*) FROM {c} GROUP BY c")).await;
    assert_eq!(groups.len(), 3, "{c}: NULL, zero and value: {groups:?}");
    assert!(
        groups.contains(&vec![None, some("2")]),
        "{c}: the NULL rows are one group apart from zero: {groups:?}"
    );

    let ordered = rows(server, &format!("SELECT ts FROM {c} ORDER BY c, ts")).await;
    assert_eq!(
        ordered[2..],
        column(&["2000", "4000"]),
        "{c}: an ascending ORDER BY puts NULL last: {ordered:?}"
    );
}

/// `avg`, `sum` and `min` of a number column over a zero, a value and two
/// NULL cells. Rejects `avg = 1.75`, the mean over four cells.
async fn check_numbers(server: &TestServer, prefix: &str) {
    for (name, low) in [("int", "7"), ("bigint", "7"), ("float", "7.5")] {
        let c = format!("{prefix}_{name}");
        let got = rows(
            server,
            &format!("SELECT AVG(c), SUM(c), MIN(c) FROM {c} WHERE ts > 1000"),
        )
        .await;
        let got: Vec<f64> = got[0]
            .iter()
            .map(|cell| cell.as_deref().and_then(|t| t.parse().ok()))
            .map(|n| n.unwrap_or_else(|| panic!("{c}: a number, got {got:?}")))
            .collect();
        let low: f64 = low.parse().expect("number");
        assert_eq!(got, [low, low, low], "{c}: one present cell feeds each");
    }
}

/// The rows sit in the live memtable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_cells_read_null_in_the_memtable() {
    let server = TestServer::start().await;
    for shape in SHAPES {
        seed(&server, "tnc_live", shape).await;
        check(&server, "tnc_live", shape).await;
    }
    check_numbers(&server, "tnc_live").await;
}

/// Every insert flushes, so the rows sit in partitions. The partitions are
/// read again after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_cells_read_null_in_partitions_and_after_a_restart() {
    let server = TestServer::start_with_timeseries_memtable_budget(1).await;
    for shape in SHAPES {
        seed(&server, "tnc_part", shape).await;
        check(&server, "tnc_part", shape).await;
    }
    check_numbers(&server, "tnc_part").await;
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path_with_timeseries_memtable_budget(dir, 1).await;
    for shape in SHAPES {
        check(&server, "tnc_part", shape).await;
    }
}

/// The memtable rows come back from the log or a checkpoint after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_cells_read_null_after_a_replay() {
    let server = TestServer::start().await;
    for shape in SHAPES {
        seed(&server, "tnc_replay", shape).await;
    }
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    for shape in SHAPES {
        check(&server, "tnc_replay", shape).await;
    }
}

/// A transaction block reads its own NULL cells, and they stay NULL after the
/// commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_cells_read_null_inside_a_block() {
    let server = TestServer::start().await;
    for shape in SHAPES {
        let c = name_of("tnc_block", shape);
        let (_, ty, zero, _) = shape;
        exec(
            &server,
            &format!(
                "CREATE COLLECTION {c} (ts BIGINT TIME_KEY, c {ty}, k INT) \
                 WITH (engine='timeseries')"
            ),
        )
        .await;
        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("INSERT INTO {c} (ts, c, k) VALUES (1000, {zero}, 1), (2000, NULL, 2)"),
        )
        .await;
        let nulls = format!("SELECT ts FROM {c} WHERE c IS NULL");
        assert_eq!(
            rows(&server, &nulls).await,
            column(&["2000"]),
            "{c}: in block"
        );
        exec(&server, "COMMIT").await;
        assert_eq!(
            rows(&server, &nulls).await,
            column(&["2000"]),
            "{c}: committed"
        );
    }
}

/// A DECIMAL column holds NULL apart from `0`, live and in partitions.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_decimal_cells_read_null() {
    for budget in [None, Some(1)] {
        let server = match budget {
            Some(bytes) => TestServer::start_with_timeseries_memtable_budget(bytes).await,
            None => TestServer::start().await,
        };
        seed(&server, "tnc_dec", &DECIMAL).await;
        check(&server, "tnc_dec", &DECIMAL).await;
    }
}

/// A continuous aggregate counts present cells alone, and a NULL GROUP BY
/// cell is a NULL key. Rejects `n = 4`, `lo = 0` for the NULL group, and a
/// key of `0` or `NaN`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_continuous_aggregate_skips_null_cells_and_keys_them_null() {
    let server = TestServer::start().await;
    for shape in &SHAPES[..3] {
        seed(&server, "tnc_cagg", shape).await;
        let c = name_of("tnc_cagg", shape);
        exec(
            &server,
            &format!(
                "CREATE CONTINUOUS AGGREGATE {c}_v ON {c} BUCKET '1m' \
                 AGGREGATE COUNT(c) AS n, MIN(c) AS lo GROUP BY c \
                 WITH (refresh_policy = 'manual')"
            ),
        )
        .await;
        exec(&server, &format!("REFRESH CONTINUOUS AGGREGATE {c}_v")).await;
        let groups = rows(&server, &format!("SELECT c, n, lo FROM {c}_v")).await;
        assert_eq!(groups.len(), 3, "{c}: NULL, zero and value: {groups:?}");
        assert!(
            groups.contains(&vec![None, some("0"), None]),
            "{c}: the NULL group has no present cell: {groups:?}"
        );
    }
}

/// The last value of a series whose newest row holds no float value is NULL.
/// Rejects `0.000000`.
///
/// Mutation: end the value lookup in `update_last_value` with `.or(Some(0.0))`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_last_value_of_a_null_cell_is_null() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION tnc_last (ts BIGINT TIME_KEY, host SYMBOL, value FLOAT, n INT) \
         WITH (engine='timeseries')",
        "ALTER COLLECTION tnc_last SET LAST_VALUE_CACHE = TRUE",
        "INSERT INTO tnc_last (ts, host, value, n) VALUES (1000, 'a', 5, 1)",
        "INSERT INTO tnc_last (ts, host, n) VALUES (2000, 'a', 2)",
    ] {
        exec(&server, sql).await;
    }
    let last = rows(&server, "SELECT LAST_VALUES('tnc_last')").await;
    assert_eq!(last.len(), 1, "one series: {last:?}");
    assert_eq!(last[0][1..], [some("2000"), None]);
}

/// A restored collection holds the NULL cells of the backup.
///
/// Mutation: reissue a NULL cell as `0` in the restore path.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_cells_read_null_after_a_restore() {
    const TENANT: u64 = 1;
    let server = TestServer::start().await;
    for shape in SHAPES {
        seed(&server, "tnc_restore", shape).await;
    }
    let stream = server
        .client
        .copy_out(&format!("COPY (BACKUP TENANT {TENANT}) TO STDOUT"))
        .await
        .expect("BACKUP TENANT");
    let mut stream = Box::pin(stream);
    let mut backup = Vec::new();
    while let Some(chunk) = stream.next().await {
        backup.extend_from_slice(&chunk.expect("backup chunk"));
    }

    let target = TestServer::start().await;
    let sink = target
        .client
        .copy_in::<_, Bytes>(&format!("COPY tenant_restore({TENANT}) FROM STDIN"))
        .await
        .expect("RESTORE TENANT");
    let mut sink = std::pin::pin!(sink);
    sink.as_mut()
        .send(Bytes::from(backup))
        .await
        .expect("send backup");
    sink.as_mut().finish().await.expect("finish restore");
    for shape in SHAPES {
        check(&target, "tnc_restore", shape).await;
    }
}
