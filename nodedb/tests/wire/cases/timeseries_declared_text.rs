// SPDX-License-Identifier: BUSL-1.1

//! A timeseries collection stores text bound for a declared TEXT or SYMBOL
//! column as that text, and stores every row of a batch.
//!
//! - `'007'` stays `'007'`, on every route and after a restart. INT, FLOAT
//!   and DECIMAL columns beside it still take their numbers.
//! - A row whose value cells are all NULL is stored with its time.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The affected count of the `INSERT` `sql`, over the simple protocol.
async fn inserted(server: &TestServer, sql: &str) -> u64 {
    let messages = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    messages
        .iter()
        .find_map(|m| match m {
            SimpleQueryMessage::CommandComplete(n) => Some(*n),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{sql}: no command tag"))
}

/// Every row of `sql`, its cells joined by `|`. NULL reads as `-`.
async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    let messages = server
        .client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    messages
        .iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("-"))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            _ => None,
        })
        .collect()
}

async fn create(server: &TestServer, collection: &str) {
    exec(
        server,
        &format!(
            "CREATE COLLECTION {collection} \
             (ts BIGINT TIME_KEY, tag TEXT, host SYMBOL, n INT, f FLOAT, d DECIMAL) \
             WITH (engine='timeseries')"
        ),
    )
    .await;
}

/// The reads that hold over the rows [`number_like_text_is_stored_as_sent`]
/// writes, before and after a restart.
async fn assert_stored_text(server: &TestServer, c: &str) {
    assert_eq!(
        rows(
            server,
            &format!("SELECT ts, tag, host FROM {c} ORDER BY ts")
        )
        .await,
        [
            "1000|007|007",
            "2000|1.5|h",
            "3000|1e5|h",
            "4000|-3|h",
            "5000|123|h",
            "6000|007|h",
            "7000|0070|h",
            "8000|007|h",
            "9000|007|h",
            "10000|1.50|h",
            "11000|a\\b|h",
        ],
        "{c}: every row reads the text it was sent"
    );
    assert_eq!(
        rows(
            server,
            &format!("SELECT ts FROM {c} WHERE tag = '007' ORDER BY ts")
        )
        .await,
        ["1000", "6000", "8000", "9000"],
        "{c}: WHERE compares text"
    );
    assert_eq!(
        rows(
            server,
            &format!("SELECT tag FROM {c} WHERE ts < 6000 ORDER BY tag")
        )
        .await,
        ["-3", "007", "1.5", "123", "1e5"],
        "{c}: ORDER BY sorts text"
    );
    assert_eq!(
        rows(server, &format!("SELECT n, f, d FROM {c} WHERE ts = 1000")).await,
        ["7|1.5|2.50"],
        "{c}: the numeric columns take their numbers"
    );
}

/// Simple, multi-row, extended, HTTP and transaction writes, then a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn number_like_text_is_stored_as_sent() {
    let server = TestServer::start().await;
    let c = "declared_text_routes";
    create(&server, c).await;

    let simple = format!(
        "INSERT INTO {c} (ts, tag, host, n, f, d) VALUES (1000, '007', '007', 7, 1.5, 2.50)"
    );
    assert_eq!(inserted(&server, &simple).await, 1);
    let multi = format!(
        "INSERT INTO {c} (ts, tag, host) VALUES \
         (2000, '1.5', 'h'), (3000, '1e5', 'h'), (4000, '-3', 'h'), (5000, '123', 'h')"
    );
    assert_eq!(inserted(&server, &multi).await, 4);

    let extended = format!("INSERT INTO {c} (ts, tag, host) VALUES (6000, '007', 'h')");
    assert_eq!(
        server
            .client
            .execute(extended.as_str(), &[])
            .await
            .expect("extended INSERT"),
        1
    );
    let prepared = format!("INSERT INTO {c} (ts, tag, host) VALUES (7000, $1, 'h')");
    assert_eq!(
        server
            .client
            .execute(prepared.as_str(), &[&"0070"])
            .await
            .expect("parameterized INSERT"),
        1
    );
    server
        .http_exec(&format!(
            "INSERT INTO {c} (ts, tag, host) VALUES (8000, '007', 'h')"
        ))
        .await;

    exec(&server, "BEGIN").await;
    let staged = format!("INSERT INTO {c} (ts, tag, host) VALUES (9000, '007', 'h')");
    assert_eq!(inserted(&server, &staged).await, 1);
    // A decimal literal in a TEXT column is its text, staged and committed.
    let literal = format!("INSERT INTO {c} (ts, tag, host) VALUES (10000, 1.50, 'h')");
    assert_eq!(inserted(&server, &literal).await, 1);
    assert_eq!(
        rows(
            &server,
            &format!("SELECT tag FROM {c} WHERE ts >= 9000 ORDER BY ts")
        )
        .await,
        ["007", "1.50"],
        "the transaction reads its staged text"
    );
    exec(&server, "COMMIT").await;
    let backslash = format!("INSERT INTO {c} (ts, tag, host) VALUES (11000, 'a\\b', 'h')");
    assert_eq!(inserted(&server, &backslash).await, 1);

    assert_stored_text(&server, c).await;

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_stored_text(&server, c).await;
}

/// A TEXT column the open transaction added takes text as sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn number_like_text_in_a_pending_column_is_stored_as_sent() {
    let server = TestServer::start().await;
    let c = "declared_text_pending";
    create(&server, c).await;
    exec(
        &server,
        &format!("INSERT INTO {c} (ts, tag) VALUES (1000, 'a')"),
    )
    .await;

    exec(&server, "BEGIN").await;
    exec(
        &server,
        &format!("ALTER COLLECTION {c} ADD COLUMN note TEXT DEFAULT 'none'"),
    )
    .await;
    let insert = format!("INSERT INTO {c} (ts, note) VALUES (2000, '007')");
    assert_eq!(inserted(&server, &insert).await, 1);
    exec(&server, "COMMIT").await;

    assert_eq!(
        rows(&server, &format!("SELECT ts, note FROM {c} ORDER BY ts")).await,
        ["1000|none", "2000|007"]
    );
}

/// The reads that hold over the rows [`a_row_of_null_cells_is_stored`]
/// writes, before and after a restart.
async fn assert_null_rows(server: &TestServer, c: &str) {
    assert_eq!(
        rows(
            server,
            &format!("SELECT ts, tag, f, d FROM {c} ORDER BY ts")
        )
        .await,
        [
            "1000|a|1.5|-",
            "2000|-|-|-",
            "3000|b|-|-",
            "4000|-|-|-",
            "5000|-|-|-",
            "6000|-|-|-",
            "7000|-|-|-",
            "8000|-|-|-",
        ],
        "{c}: every row is stored, its omitted and NULL cells NULL"
    );
}

/// A row with no value cell is stored: in a batch, alone, omitted, over the
/// extended protocol, HTTP, a transaction, and with `RETURNING`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_row_of_null_cells_is_stored() {
    let server = TestServer::start().await;
    let c = "declared_text_nulls";
    create(&server, c).await;

    let batch = format!(
        "INSERT INTO {c} (ts, tag, f) VALUES (1000, 'a', 1.5), (2000, NULL, NULL), (3000, 'b', NULL)"
    );
    assert_eq!(inserted(&server, &batch).await, 3);
    let alone = format!("INSERT INTO {c} (ts, tag) VALUES (4000, NULL)");
    assert_eq!(inserted(&server, &alone).await, 1);
    let omitted = format!("INSERT INTO {c} (ts) VALUES (5000)");
    assert_eq!(
        server
            .client
            .execute(omitted.as_str(), &[])
            .await
            .expect("extended INSERT"),
        1
    );
    server
        .http_exec(&format!("INSERT INTO {c} (ts) VALUES (6000)"))
        .await;

    exec(&server, "BEGIN").await;
    let staged = format!("INSERT INTO {c} (ts) VALUES (7000)");
    assert_eq!(inserted(&server, &staged).await, 1);
    assert_eq!(
        rows(&server, &format!("SELECT ts, tag FROM {c} WHERE ts = 7000")).await,
        ["7000|-"],
        "the transaction reads its staged row"
    );
    exec(&server, "COMMIT").await;

    assert_eq!(
        rows(
            &server,
            &format!("INSERT INTO {c} (ts) VALUES (8000) RETURNING ts, tag")
        )
        .await,
        ["8000|-"]
    );

    assert_null_rows(&server, c).await;

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    assert_null_rows(&server, c).await;
}
