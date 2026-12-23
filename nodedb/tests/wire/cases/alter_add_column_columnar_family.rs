// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ... ADD COLUMN` on columnar, timeseries and spatial collections.
//!
//! A row written before the ALTER reads the added column as its DEFAULT, or
//! NULL without one. A row written after carries its own value. A WHERE on
//! the added column matches the older rows by that DEFAULT. Each case reads
//! rows held in the live memtable and rows in flushed segments or
//! partitions:
//! - columnar: a server that flushes every two rows puts segments on both
//!   sides of the ALTER
//! - timeseries: the ALTER flushes the memtable, so the older rows are read
//!   from a partition that predates the column
//!
//! A key column cannot be added: PRIMARY KEY, TIME_KEY and SPATIAL_INDEX are
//! refused with `0A000`, as is a DEFAULT that mints a value per row.

use crate::harness::TestServer;

/// Every row of `sql`, its columns joined by a tab. NULL reads as an empty
/// field.
async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_text_joined(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn owned(rows: &[&str]) -> Vec<String> {
    rows.iter().map(|r| r.to_string()).collect()
}

async fn create_col_and_ts(server: &TestServer, col: &str, ts: &str) {
    exec(
        server,
        &format!("CREATE COLLECTION {col} (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')"),
    )
    .await;
    exec(
        server,
        &format!(
            "CREATE COLLECTION {ts} COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) WITH (engine='timeseries')"
        ),
    )
    .await;
}

/// The DEFAULT, NULL and WHERE behaviour every engine shares, on collection
/// `name` whose rows `a` and `b` precede the ALTER. `insert_c` writes row
/// `c` with `region = 'south'`, and `order` is the column rows sort by.
async fn assert_added_columns(server: &TestServer, name: &str, insert_c: &str, order: &str) {
    exec(
        server,
        &format!("ALTER COLLECTION {name} ADD COLUMN region TEXT DEFAULT 'north'"),
    )
    .await;
    exec(server, insert_c).await;

    assert_eq!(
        rows(
            server,
            &format!("SELECT id, region FROM {name} ORDER BY {order}")
        )
        .await,
        owned(&["a\tnorth", "b\tnorth", "c\tsouth"]),
        "older rows read the DEFAULT, a newer row its own value"
    );
    assert_eq!(
        rows(
            server,
            &format!("SELECT id FROM {name} WHERE region = 'north' ORDER BY {order}")
        )
        .await,
        owned(&["a", "b"]),
        "a WHERE on the added column matches the older rows by the DEFAULT"
    );
    assert_eq!(
        rows(
            server,
            &format!("SELECT id FROM {name} WHERE region = 'south'")
        )
        .await,
        owned(&["c"]),
    );

    exec(
        server,
        &format!("ALTER COLLECTION {name} ADD COLUMN note TEXT"),
    )
    .await;
    assert_eq!(
        rows(
            server,
            &format!("SELECT id, note FROM {name} ORDER BY {order}")
        )
        .await,
        owned(&["a\t", "b\t", "c\t"]),
        "a column added without a DEFAULT reads NULL in every older row"
    );
    server
        .expect_error(
            &format!("ALTER COLLECTION {name} ADD COLUMN region TEXT"),
            "42P07",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_add_column_reads_the_default_in_memtable_rows() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_col (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_col (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    assert_added_columns(
        &server,
        "acf_col",
        "INSERT INTO acf_col (id, v, region) VALUES ('c', 3, 'south')",
        "id",
    )
    .await;
}

/// The server flushes every two rows: `a` and `b` land in a segment written
/// before the ALTER, `c` and `d` in one written after it, and `e` stays in
/// the memtable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_add_column_reads_the_default_across_flushed_segments() {
    let server = TestServer::start_with_columnar_flush_threshold(2).await;
    exec(
        &server,
        "CREATE COLLECTION acf_seg (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_seg (id, v) VALUES ('a', 1), ('b', 2)",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION acf_seg ADD COLUMN level INT DEFAULT 5",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_seg (id, v, level) VALUES ('c', 3, 7), ('d', 4, 8)",
    )
    .await;
    exec(&server, "INSERT INTO acf_seg (id, v) VALUES ('e', 5)").await;

    assert_eq!(
        rows(&server, "SELECT id, level FROM acf_seg ORDER BY id").await,
        owned(&["a\t5", "b\t5", "c\t7", "d\t8", "e\t5"]),
        "the older segment reads the DEFAULT; a later row omitting the column takes it too"
    );
    assert_eq!(
        rows(
            &server,
            "SELECT id FROM acf_seg WHERE level = 5 ORDER BY id"
        )
        .await,
        owned(&["a", "b", "e"]),
        "block pruning on the absent column reads the DEFAULT"
    );
    assert_eq!(
        rows(
            &server,
            "SELECT id FROM acf_seg WHERE level > 6 ORDER BY id"
        )
        .await,
        owned(&["c", "d"]),
        "a predicate the DEFAULT fails rules the older segment out"
    );
    assert_eq!(
        rows(&server, "SELECT SUM(level) FROM acf_seg").await,
        owned(&["30"]),
        "an aggregate counts the DEFAULT of every older row"
    );

    exec(&server, "ALTER COLLECTION acf_seg ADD COLUMN note TEXT").await;
    exec(
        &server,
        "INSERT INTO acf_seg (id, v, note) VALUES ('f', 6, 'kept'), ('g', 7, 'kept')",
    )
    .await;
    assert_eq!(
        rows(&server, "SELECT id, note FROM acf_seg ORDER BY id").await,
        owned(&["a\t", "b\t", "c\t", "d\t", "e\t", "f\tkept", "g\tkept"]),
        "a column added without a DEFAULT reads NULL in every older segment"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_add_key_or_minting_column_is_refused() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_ref (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar')",
    )
    .await;
    server
        .expect_error(
            "ALTER COLLECTION acf_ref ADD COLUMN k2 INT PRIMARY KEY DEFAULT 0",
            "0A000",
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION acf_ref ADD COLUMN u TEXT DEFAULT UUID_V7",
            "0A000",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_add_column_reads_the_default_in_older_partitions() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_ts COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_ts (id, ts, v) VALUES ('a', 1000, 1), ('b', 2000, 2)",
    )
    .await;
    assert_added_columns(
        &server,
        "acf_ts",
        "INSERT INTO acf_ts (id, ts, v, region) VALUES ('c', 3000, 3, 'south')",
        "ts",
    )
    .await;
    assert_eq!(
        rows(
            &server,
            "SELECT COUNT(*) FROM acf_ts WHERE region = 'north'"
        )
        .await,
        owned(&["2"]),
        "an aggregate over the older partition filters on the DEFAULT"
    );

    // The declared type types the column, never a value a write carries.
    exec(
        &server,
        "ALTER COLLECTION acf_ts ADD COLUMN level INT DEFAULT 5",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_ts (id, ts, v, level) VALUES ('d', 4000, 4, 7)",
    )
    .await;
    assert_eq!(
        rows(&server, "SELECT id, level FROM acf_ts ORDER BY ts").await,
        owned(&["a\t5", "b\t5", "c\t5", "d\t7"]),
    );
    assert_eq!(
        rows(&server, "SELECT SUM(level) FROM acf_ts").await,
        owned(&["22"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_add_time_key_column_is_refused() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_ts_ref COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    )
    .await;
    server
        .expect_error(
            "ALTER COLLECTION acf_ts_ref ADD COLUMN ts2 BIGINT TIME_KEY",
            "0A000",
        )
        .await;
}

/// A number or time column added without a DEFAULT reads NULL in an older
/// row, never 0 or 1970-01-01, and a later row holds its own zero.
///
/// Mutation: fill an added `Int64` column with `ColumnValue::Int64(0)`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_add_number_column_without_a_default_reads_null() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_ts_null COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_ts_null (id, ts, v) VALUES ('a', 1000, 1)",
    )
    .await;
    for (column, ty, zero) in [
        ("small", "INT", "0"),
        ("large", "BIGINT", "0"),
        ("seen", "TIMESTAMP", "'1970-01-01 00:00:00'"),
    ] {
        exec(
            &server,
            &format!("ALTER COLLECTION acf_ts_null ADD COLUMN {column} {ty}"),
        )
        .await;
        exec(
            &server,
            &format!(
                "INSERT INTO acf_ts_null (id, ts, v, {column}) VALUES ('{column}', 2000, 2, {zero})"
            ),
        )
        .await;
        assert_eq!(
            rows(
                &server,
                &format!("SELECT id FROM acf_ts_null WHERE {column} = {zero}")
            )
            .await,
            owned(&[column]),
            "{column}: the stored zero is a value"
        );
        assert_eq!(
            rows(
                &server,
                &format!("SELECT id FROM acf_ts_null WHERE {column} IS NULL AND id = 'a'")
            )
            .await,
            owned(&["a"]),
            "{column}: the older row reads NULL"
        );
    }
}

/// A column added inside a rolled-back transaction leaves no trace on any
/// engine: the same name is added again with another type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_add_column_leaves_no_column() {
    let server = TestServer::start().await;
    create_col_and_ts(&server, "acf_txn_col", "acf_txn_ts").await;
    exec(&server, "INSERT INTO acf_txn_col (id, v) VALUES ('a', 1)").await;
    exec(
        &server,
        "INSERT INTO acf_txn_ts (id, ts, v) VALUES ('a', 1000, 1)",
    )
    .await;

    for name in ["acf_txn_col", "acf_txn_ts"] {
        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("ALTER COLLECTION {name} ADD COLUMN extra INT DEFAULT 5"),
        )
        .await;
        exec(&server, "ROLLBACK").await;

        exec(
            &server,
            &format!("ALTER COLLECTION {name} ADD COLUMN extra TEXT DEFAULT 'kept'"),
        )
        .await;
        assert_eq!(
            rows(&server, &format!("SELECT id, extra FROM {name}")).await,
            owned(&["a\tkept"]),
            "{name}: the committed column replaces the rolled-back one"
        );
    }
}

/// A staged INSERT that sets the added column builds the first engine of a
/// fresh collection on its core. The engine holds only committed columns, so
/// after ROLLBACK the same name can be added again with another type.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_add_column_with_a_staged_insert_leaves_no_column() {
    let server = TestServer::start().await;
    create_col_and_ts(&server, "acf_txw_col", "acf_txw_ts").await;

    for (name, staged, kept) in [
        (
            "acf_txw_col",
            "INSERT INTO acf_txw_col (id, v, extra) VALUES ('a', 1, 6)",
            "INSERT INTO acf_txw_col (id, v, extra) VALUES ('b', 2, 'own')",
        ),
        (
            "acf_txw_ts",
            "INSERT INTO acf_txw_ts (id, ts, v, extra) VALUES ('a', 1000, 1, 6)",
            "INSERT INTO acf_txw_ts (id, ts, v, extra) VALUES ('b', 2000, 2, 'own')",
        ),
    ] {
        exec(&server, "BEGIN").await;
        exec(
            &server,
            &format!("ALTER COLLECTION {name} ADD COLUMN extra INT DEFAULT 5"),
        )
        .await;
        exec(&server, staged).await;
        assert_eq!(
            rows(&server, &format!("SELECT id, extra FROM {name}")).await,
            owned(&["a\t6"]),
            "{name}: the transaction reads its staged row with the added column"
        );
        exec(&server, "ROLLBACK").await;

        exec(
            &server,
            &format!("ALTER COLLECTION {name} ADD COLUMN extra TEXT DEFAULT 'kept'"),
        )
        .await;
        exec(&server, kept).await;
        assert_eq!(
            rows(&server, &format!("SELECT id, extra FROM {name}")).await,
            owned(&["b\town"]),
            "{name}: the committed TEXT column replaces the rolled-back INT one"
        );
        assert_eq!(
            rows(
                &server,
                &format!("SELECT id FROM {name} WHERE extra = 'own'")
            )
            .await,
            owned(&["b"]),
            "{name}: a WHERE on the TEXT column matches"
        );
    }
}

/// Inside the transaction that added it, a committed timeseries row reads the
/// pending column as its DEFAULT. A GROUP BY on it merges the committed rows
/// into the DEFAULT's group, next to the staged row's own group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_timeseries_column_reads_the_default_in_committed_rows() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_txr_ts COLUMNS (id TEXT, ts BIGINT TIME_KEY, v INT) \
         WITH (engine='timeseries')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_txr_ts (id, ts, v) VALUES ('a', 1000, 1), ('b', 2000, 2)",
    )
    .await;

    exec(&server, "BEGIN").await;
    exec(
        &server,
        "ALTER COLLECTION acf_txr_ts ADD COLUMN extra INT DEFAULT 5",
    )
    .await;
    assert_eq!(
        rows(&server, "SELECT id, extra FROM acf_txr_ts ORDER BY ts").await,
        owned(&["a\t5", "b\t5"]),
        "committed rows read the pending column's DEFAULT"
    );
    exec(
        &server,
        "INSERT INTO acf_txr_ts (id, ts, v, extra) VALUES ('c', 3000, 3, 6)",
    )
    .await;
    assert_eq!(
        rows(
            &server,
            "SELECT extra, COUNT(*) FROM acf_txr_ts GROUP BY extra ORDER BY extra"
        )
        .await,
        owned(&["5\t2", "6\t1"]),
        "the committed rows group under the DEFAULT, the staged row under its value"
    );
    exec(&server, "ROLLBACK").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_add_column_reads_the_default_in_older_rows() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_spa COLUMNS (id TEXT, loc GEOMETRY) WITH (engine='spatial')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO acf_spa (id, loc) VALUES ('a', ST_Point(1, 2)), ('b', ST_Point(3, 4))",
    )
    .await;
    assert_added_columns(
        &server,
        "acf_spa",
        "INSERT INTO acf_spa (id, loc, region) VALUES ('c', ST_Point(5, 6), 'south')",
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_add_indexed_geometry_column_is_refused() {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION acf_spa_ref COLUMNS (id TEXT, loc GEOMETRY) WITH (engine='spatial')",
    )
    .await;
    server
        .expect_error(
            "ALTER COLLECTION acf_spa_ref ADD COLUMN loc2 GEOMETRY SPATIAL_INDEX",
            "0A000",
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION acf_spa_ref ADD COLUMN k2 TEXT PRIMARY KEY DEFAULT 'k'",
            "0A000",
        )
        .await;
}
