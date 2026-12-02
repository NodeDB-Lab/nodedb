// SPDX-License-Identifier: BUSL-1.1

//! A cursor's FETCH and a `COPY ... TO` export answer the plain SELECT's
//! result set: its column names and order, its Control-Plane values
//! (`nextval`), its star expansion with no hidden keys, and its masks.

use crate::harness::TestServer;

const PASSWORD: &str = "shape-copier-secret-1";

/// Column names and cell texts of `sql` on `client`. NULL reads as `None`.
async fn result_set(
    client: &tokio_postgres::Client,
    sql: &str,
) -> (Vec<String>, Vec<Vec<Option<String>>>) {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut columns = Vec::new();
    let mut rows = Vec::new();
    for message in messages {
        match message {
            tokio_postgres::SimpleQueryMessage::RowDescription(described) => {
                columns = described.iter().map(|c| c.name().to_string()).collect();
            }
            tokio_postgres::SimpleQueryMessage::Row(row) => {
                if columns.is_empty() {
                    columns = row.columns().iter().map(|c| c.name().to_string()).collect();
                }
                rows.push(
                    (0..row.len())
                        .map(|i| row.get(i).map(str::to_string))
                        .collect(),
                );
            }
            _ => {}
        }
    }
    (columns, rows)
}

/// A temp directory and a path inside it that COPY TO creates.
fn output_path(suffix: &str) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().expect("create tempdir");
    let path = dir.path().join(format!("shaped{suffix}"));
    (dir, path.to_string_lossy().into_owned())
}

/// The header and data lines of a CSV export with no quoted fields.
fn csv_lines(path: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let content = std::fs::read_to_string(path).expect("read export");
    let mut lines = content
        .lines()
        .map(|line| line.split(',').map(str::to_string).collect::<Vec<String>>());
    let header = lines.next().expect("export has a header line");
    (header, lines.collect())
}

/// Create sequence `shp_seq` and collection `shp_t` holding x = 10, 20, 30.
async fn seed_sequence_rows(srv: &TestServer) {
    srv.exec("CREATE SEQUENCE shp_seq").await.expect("sequence");
    srv.exec("CREATE COLLECTION shp_t (id TEXT PRIMARY KEY, x INT)")
        .await
        .expect("collection");
    for (id, x) in [("a", 10), ("b", 20), ("c", 30)] {
        srv.exec(&format!("INSERT INTO shp_t (id, x) VALUES ('{id}', {x})"))
            .await
            .expect("insert");
    }
}

/// The parsed integers of column `index` across `rows`, sorted.
fn sorted_ints(rows: &[Vec<Option<String>>], index: usize) -> Vec<i64> {
    let mut values: Vec<i64> = rows
        .iter()
        .map(|row| {
            row[index]
                .as_deref()
                .unwrap_or_else(|| panic!("NULL in column {index}: {rows:?}"))
                .parse()
                .unwrap_or_else(|e| panic!("column {index} is not an integer: {e}: {rows:?}"))
        })
        .collect();
    values.sort_unstable();
    values
}

const SEQUENCE_QUERY: &str = "SELECT nextval('shp_seq'), x FROM shp_t ORDER BY x";

/// FETCH over a SELECT with a `nextval` entry answers the plain SELECT's
/// column names and order, with every `nextval` cell stamped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_fetch_stamps_nextval_like_the_plain_select() {
    let srv = TestServer::start().await;
    seed_sequence_rows(&srv).await;
    let client: &tokio_postgres::Client = &srv.client;

    let (plain_columns, plain_rows) = result_set(client, SEQUENCE_QUERY).await;
    assert_eq!(plain_columns.len(), 2, "{plain_columns:?}");
    assert_eq!(sorted_ints(&plain_rows, 0), vec![1, 2, 3], "{plain_rows:?}");

    srv.exec("BEGIN").await.expect("begin");
    srv.exec(&format!("DECLARE shp_cur CURSOR FOR {SEQUENCE_QUERY}"))
        .await
        .expect("declare");
    let (fetched_columns, fetched_rows) = result_set(client, "FETCH ALL FROM shp_cur").await;
    srv.exec("CLOSE shp_cur").await.expect("close");
    srv.exec("COMMIT").await.expect("commit");

    assert_eq!(fetched_columns, plain_columns, "same names, same order");
    let xs: Vec<Option<String>> = fetched_rows.iter().map(|row| row[1].clone()).collect();
    let plain_xs: Vec<Option<String>> = plain_rows.iter().map(|row| row[1].clone()).collect();
    assert_eq!(
        xs, plain_xs,
        "same rows in the same order: {fetched_rows:?}"
    );
    assert_eq!(
        sorted_ints(&fetched_rows, 0),
        vec![4, 5, 6],
        "the cursor stamps one fresh nextval per row: {fetched_rows:?}"
    );
}

/// `COPY (query) TO` writes the plain SELECT's columns in its order, with
/// every `nextval` cell stamped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_query_to_stamps_nextval_like_the_plain_select() {
    let srv = TestServer::start().await;
    seed_sequence_rows(&srv).await;
    let client: &tokio_postgres::Client = &srv.client;

    let (plain_columns, plain_rows) = result_set(client, SEQUENCE_QUERY).await;
    assert_eq!(sorted_ints(&plain_rows, 0), vec![1, 2, 3], "{plain_rows:?}");

    let (_dir, csv_path) = output_path(".csv");
    srv.exec(&format!(
        "COPY ({SEQUENCE_QUERY}) TO '{csv_path}' WITH (FORMAT csv, HEADER true)"
    ))
    .await
    .expect("copy to csv");
    let (header, lines) = csv_lines(&csv_path);
    assert_eq!(header, plain_columns, "same names, same order");
    let xs: Vec<String> = lines.iter().map(|line| line[1].clone()).collect();
    let plain_xs: Vec<String> = plain_rows
        .iter()
        .map(|row| row[1].clone().unwrap_or_default())
        .collect();
    assert_eq!(xs, plain_xs, "same rows in the same order: {lines:?}");
    let exported: Vec<Vec<Option<String>>> = lines
        .iter()
        .map(|line| line.iter().map(|cell| Some(cell.clone())).collect())
        .collect();
    assert_eq!(
        sorted_ints(&exported, 0),
        vec![4, 5, 6],
        "the export stamps one fresh nextval per row: {lines:?}"
    );

    let (_ndjson_dir, ndjson_path) = output_path(".ndjson");
    srv.exec(&format!("COPY ({SEQUENCE_QUERY}) TO '{ndjson_path}'"))
        .await
        .expect("copy to ndjson");
    let content = std::fs::read_to_string(&ndjson_path).expect("read ndjson");
    let first_key = format!("{{\"{}\":", plain_columns[0]);
    for line in content.lines() {
        assert!(
            line.starts_with(&first_key),
            "each object leads with the first column: {line}"
        );
        let object: serde_json::Value = serde_json::from_str(line).expect("ndjson line");
        assert!(
            object[plain_columns[0].as_str()].is_i64(),
            "nextval is stamped: {line}"
        );
    }
}

/// A cursor and a COPY TO over `SELECT *` on a strict bitemporal collection
/// list the plain SELECT's columns, with no reserved or working keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_and_copy_list_the_plain_star_columns() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION shp_strict (id STRING PRIMARY KEY, value STRING, n INT) \
         WITH (engine='document_strict', bitemporal=true)",
    )
    .await
    .expect("create strict collection");
    srv.exec("INSERT INTO shp_strict (id, value, n) VALUES ('r1', 'hello', 7)")
        .await
        .expect("insert");
    let client: &tokio_postgres::Client = &srv.client;

    let (plain_columns, plain_rows) = result_set(client, "SELECT * FROM shp_strict").await;
    assert!(
        plain_columns.iter().all(|c| !c.starts_with("__")),
        "{plain_columns:?}"
    );

    srv.exec("BEGIN").await.expect("begin");
    srv.exec("DECLARE shp_star CURSOR FOR SELECT * FROM shp_strict")
        .await
        .expect("declare");
    let (fetched_columns, fetched_rows) = result_set(client, "FETCH ALL FROM shp_star").await;
    srv.exec("CLOSE shp_star").await.expect("close");
    srv.exec("COMMIT").await.expect("commit");
    assert_eq!(fetched_columns, plain_columns);
    assert_eq!(fetched_rows, plain_rows);

    let (_dir, csv_path) = output_path(".csv");
    srv.exec(&format!(
        "COPY shp_strict TO '{csv_path}' WITH (FORMAT csv, HEADER true)"
    ))
    .await
    .expect("copy table to csv");
    let (header, lines) = csv_lines(&csv_path);
    assert_eq!(header, plain_columns, "the export lists the star columns");
    let plain_cells: Vec<Vec<String>> = plain_rows
        .iter()
        .map(|row| row.iter().map(|c| c.clone().unwrap_or_default()).collect())
        .collect();
    assert_eq!(lines, plain_cells);
}

/// A column a redaction policy masks for the reader is masked in FETCH and
/// in a COPY TO export, as the plain SELECT masks it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_and_copy_mask_a_redacted_column() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION shp_users (id BIGINT PRIMARY KEY, name TEXT, ssn TEXT) \
         WITH (engine = 'kv')",
    )
    .await
    .expect("collection");
    srv.exec("INSERT INTO shp_users (id, name, ssn) VALUES (1, 'ali', '123-45-6789')")
        .await
        .expect("insert");
    // COPY TO is superuser-only, so the masked reader is a superuser that
    // also holds the role the policy names.
    srv.exec(&format!(
        "CREATE USER shp_copier PASSWORD '{PASSWORD}' ROLE superuser"
    ))
    .await
    .expect("create user");
    srv.exec("GRANT ROLE readwrite TO shp_copier")
        .await
        .expect("grant role");
    srv.exec(
        "CREATE REDACTION POLICY shp_users_ssn ON shp_users FOR ROLE readwrite (ssn MASK '***')",
    )
    .await
    .expect("policy");
    let (client, handle) = srv
        .connect_as("shp_copier", PASSWORD)
        .await
        .expect("connect");

    let query = "SELECT name, ssn FROM shp_users";
    let (plain_columns, plain_rows) = result_set(&client, query).await;
    assert_eq!(
        plain_rows,
        vec![vec![Some("ali".to_string()), Some("***".to_string())]],
        "the plain SELECT masks ssn"
    );

    client.simple_query("BEGIN").await.expect("begin");
    client
        .simple_query(&format!("DECLARE shp_mask CURSOR FOR {query}"))
        .await
        .expect("declare");
    let (fetched_columns, fetched_rows) = result_set(&client, "FETCH ALL FROM shp_mask").await;
    client.simple_query("COMMIT").await.expect("commit");
    assert_eq!(fetched_columns, plain_columns);
    assert_eq!(fetched_rows, plain_rows, "the cursor masks ssn");

    let (_dir, csv_path) = output_path(".csv");
    client
        .simple_query(&format!(
            "COPY ({query}) TO '{csv_path}' WITH (FORMAT csv, HEADER true)"
        ))
        .await
        .expect("copy query to csv");
    let (header, lines) = csv_lines(&csv_path);
    assert_eq!(header, plain_columns);
    assert_eq!(
        lines,
        vec![vec!["ali".to_string(), "***".to_string()]],
        "the export masks ssn"
    );

    let (_table_dir, table_path) = output_path(".ndjson");
    client
        .simple_query(&format!("COPY shp_users TO '{table_path}'"))
        .await
        .expect("copy table to ndjson");
    let content = std::fs::read_to_string(&table_path).expect("read ndjson");
    assert!(
        !content.contains("123-45-6789"),
        "the table export masks ssn: {content}"
    );
    assert!(content.contains("***"), "{content}");

    drop(client);
    handle.abort();
}
