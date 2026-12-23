// SPDX-License-Identifier: BUSL-1.1

//! Collections with a spatially indexed `loc`, and the rows a spatial
//! predicate matches in them.

use crate::harness::TestServer;

pub(super) const HOME: &str = "ST_Point(1, 1)";
pub(super) const OTHER_SRID: &str = "ST_SetSRID(ST_Point(1, 1), 3857)";
pub(super) const WITHIN: &str = "ST_DWithin(loc, ST_Point(1, 1), 1000)";
pub(super) const COLUMNAR_FAMILY: [&str; 2] = ["spatial", "columnar"];
pub(super) const ENGINES: [&str; 4] = [
    "spatial",
    "columnar",
    "document_strict",
    "document_schemaless",
];

pub(super) async fn run(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The rows of `sql` in result order, each as its columns joined by `:`.
pub(super) async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row.join(":"))
        .collect()
}

/// `columns` of every row the spatial predicate matches, sorted. A row the
/// scan returns twice is listed twice.
pub(super) async fn matched_columns(server: &TestServer, name: &str, columns: &str) -> Vec<String> {
    let mut found = rows(
        server,
        &format!("SELECT {columns} FROM {name} WHERE {WITHIN}"),
    )
    .await;
    found.sort();
    found
}

/// Every row the spatial predicate matches as `id:n`, sorted.
pub(super) async fn matched(server: &TestServer, name: &str) -> Vec<String> {
    matched_columns(server, name, "id, n").await
}

/// Create `name` in `engine` with a TEXT key and a spatially indexed `loc`.
pub(super) async fn create(server: &TestServer, name: &str, engine: &str) {
    if engine == "document_schemaless" {
        run(server, &format!("CREATE COLLECTION {name}")).await;
        run(
            server,
            &format!("CREATE SPATIAL INDEX ON {name} FIELDS loc"),
        )
        .await;
        return;
    }
    run(
        server,
        &format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INT, loc GEOMETRY SPATIAL_INDEX) \
             WITH (engine='{engine}')"
        ),
    )
    .await;
}

/// Insert row `id` with `n` at the point the spatial predicate matches.
pub(super) async fn insert(server: &TestServer, name: &str, id: &str, n: i64) {
    run(
        server,
        &format!("INSERT INTO {name} (id, n, loc) VALUES ('{id}', {n}, {HOME})"),
    )
    .await;
}
