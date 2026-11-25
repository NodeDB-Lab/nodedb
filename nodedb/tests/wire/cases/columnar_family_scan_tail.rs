// SPDX-License-Identifier: BUSL-1.1

//! A columnar, timeseries or spatial scan answers `OFFSET`, `DISTINCT` and
//! window functions over the whole collection, on a server with several Data
//! Plane cores.
//!
//! None of the three scan leaves holds an OFFSET, DISTINCT or window
//! function. Each value below is a permutation of the insert order, so a cut
//! taken on a leaf before the skip, the dedup or the window returns the wrong
//! rows.

use crate::harness::TestServer;

const ROWS: usize = 200;
const CORES: usize = 4;
const GROUPS: usize = 4;

/// The value stored in row `i`: a permutation of `0..ROWS`.
fn value_of(i: usize) -> usize {
    (i * 37) % ROWS
}

#[derive(Clone, Copy)]
enum Engine {
    Columnar,
    Timeseries,
    Spatial,
}

impl Engine {
    fn create(self, collection: &str) -> String {
        match self {
            Engine::Columnar => format!(
                "CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, v INT, g INT) \
                 WITH (engine='columnar')"
            ),
            Engine::Timeseries => format!(
                "CREATE COLLECTION {collection} (ts BIGINT TIME_KEY, v BIGINT, g BIGINT) \
                 WITH (engine='timeseries')"
            ),
            Engine::Spatial => format!(
                "CREATE COLLECTION {collection} \
                 (id TEXT PRIMARY KEY, v INT, g INT, loc GEOMETRY SPATIAL_INDEX) \
                 WITH (engine='spatial')"
            ),
        }
    }

    fn insert(self, collection: &str) -> String {
        let g = |i: usize| i % GROUPS;
        let tuples: Vec<String> = (0..ROWS)
            .map(|i| match self {
                Engine::Columnar => format!("('r{i:03}', {}, {})", value_of(i), g(i)),
                Engine::Timeseries => format!("({}, {}, {})", 1000 + i, value_of(i), g(i)),
                Engine::Spatial => format!(
                    "('r{i:03}', {}, {}, ST_Point({}, {}))",
                    value_of(i),
                    g(i),
                    i % 90,
                    i % 45
                ),
            })
            .collect();
        let columns = match self {
            Engine::Columnar => "id, v, g",
            Engine::Timeseries => "ts, v, g",
            Engine::Spatial => "id, v, g, loc",
        };
        format!(
            "INSERT INTO {collection} ({columns}) VALUES {}",
            tuples.join(", ")
        )
    }
}

async fn seeded(engine: Engine, collection: &str) -> TestServer {
    let server = TestServer::start_multicores(CORES).await;
    server
        .exec(&engine.create(collection))
        .await
        .unwrap_or_else(|e| panic!("create {collection}: {e}"));
    server
        .exec(&engine.insert(collection))
        .await
        .unwrap_or_else(|e| panic!("insert into {collection}: {e}"));
    server
}

async fn column(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

fn strings(values: impl IntoIterator<Item = usize>) -> Vec<String> {
    values.into_iter().map(|v| v.to_string()).collect()
}

async fn offset_skips_the_sorted_rows(engine: Engine, collection: &str) {
    let server = seeded(engine, collection).await;
    let sql = format!("SELECT v FROM {collection} ORDER BY v LIMIT 3 OFFSET 2");
    assert_eq!(
        column(&server, &sql).await,
        strings([2, 3, 4]),
        "{sql}: OFFSET 2 skips the two lowest values"
    );
    let sql = format!("SELECT v FROM {collection} ORDER BY v DESC LIMIT 3 OFFSET 2");
    assert_eq!(
        column(&server, &sql).await,
        strings([ROWS - 3, ROWS - 4, ROWS - 5]),
        "{sql}: OFFSET 2 skips the two highest values"
    );
}

async fn distinct_returns_each_group_once(engine: Engine, collection: &str) {
    let server = seeded(engine, collection).await;
    let sql = format!("SELECT DISTINCT g FROM {collection} ORDER BY g");
    assert_eq!(
        column(&server, &sql).await,
        strings(0..GROUPS),
        "{sql}: DISTINCT g returns each group once"
    );
}

async fn window_numbers_every_row(engine: Engine, collection: &str) {
    let server = seeded(engine, collection).await;
    let sql = format!("SELECT v, row_number() OVER (ORDER BY v) AS rn FROM {collection}");
    let rows = server
        .query_rows(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(rows.len(), ROWS, "{sql}: every row is numbered");
    for row in &rows {
        let v: usize = row[0].parse().expect("integer value");
        let rn: usize = row[1].parse().expect("integer row number");
        assert_eq!(rn, v + 1, "{sql}: row {v} is numbered by its rank");
    }

    // The window numbers every row before the LIMIT cuts them.
    let sql = format!(
        "SELECT v, row_number() OVER (ORDER BY v) AS rn FROM {collection} \
         ORDER BY v DESC LIMIT 3"
    );
    let rows = server
        .query_rows(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let got: Vec<(String, String)> = rows.iter().map(|r| (r[0].clone(), r[1].clone())).collect();
    let want: Vec<(String, String)> = [ROWS - 1, ROWS - 2, ROWS - 3]
        .into_iter()
        .map(|v| (v.to_string(), (v + 1).to_string()))
        .collect();
    assert_eq!(got, want, "{sql}: the top rows keep their full-table rank");
}

async fn group_by_counts_every_row(engine: Engine, collection: &str) {
    let server = seeded(engine, collection).await;
    let sql = format!("SELECT g, COUNT(*) FROM {collection} GROUP BY g ORDER BY g");
    let rows = server
        .query_rows(&sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let got: Vec<(String, String)> = rows.iter().map(|r| (r[0].clone(), r[1].clone())).collect();
    let want: Vec<(String, String)> = (0..GROUPS)
        .map(|g| (g.to_string(), (ROWS / GROUPS).to_string()))
        .collect();
    assert_eq!(got, want, "{sql}: each group counts its rows");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_offset_skips_the_sorted_rows() {
    offset_skips_the_sorted_rows(Engine::Columnar, "col_offset").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_distinct_returns_each_group_once() {
    distinct_returns_each_group_once(Engine::Columnar, "col_distinct").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_window_numbers_every_row() {
    window_numbers_every_row(Engine::Columnar, "col_window").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn columnar_group_by_counts_every_row() {
    group_by_counts_every_row(Engine::Columnar, "col_group").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_offset_skips_the_sorted_rows() {
    offset_skips_the_sorted_rows(Engine::Timeseries, "ts_offset").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_distinct_returns_each_group_once() {
    distinct_returns_each_group_once(Engine::Timeseries, "ts_distinct").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_window_numbers_every_row() {
    window_numbers_every_row(Engine::Timeseries, "ts_window").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_group_by_counts_every_row() {
    group_by_counts_every_row(Engine::Timeseries, "ts_group").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_offset_skips_the_sorted_rows() {
    offset_skips_the_sorted_rows(Engine::Spatial, "sp_offset").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_distinct_returns_each_group_once() {
    distinct_returns_each_group_once(Engine::Spatial, "sp_distinct").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_window_numbers_every_row() {
    window_numbers_every_row(Engine::Spatial, "sp_window").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spatial_group_by_counts_every_row() {
    group_by_counts_every_row(Engine::Spatial, "sp_group").await;
}
