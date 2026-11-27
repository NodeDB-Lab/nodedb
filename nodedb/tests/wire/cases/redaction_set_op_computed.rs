// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane computed columns in set-operation branches read masked
//! values, as a plain SELECT's do.
//!
//! A SELECT-list entry that calls a sequence accessor is evaluated on the
//! Control Plane after column redaction. In a plain SELECT it reads the
//! masked value of a redacted column and is not refused. The same entry in
//! a `UNION`, `INTERSECT` or `EXCEPT` branch must read the same masked value,
//! raise no `42501`, and leave each stored cell masked exactly once.

use crate::harness::TestServer;

const PASSWORD: &str = "redact-setop-secret-1";

/// Rows of `sql` on `client`, or the SQLSTATE and message of the error.
async fn rows_on(
    client: &tokio_postgres::Client,
    sql: &str,
) -> Result<Vec<Vec<String>>, (String, String)> {
    match client.simple_query(sql).await {
        Ok(messages) => Ok(messages
            .iter()
            .filter_map(|message| match message {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                    (0..row.len())
                        .map(|i| row.get(i).unwrap_or("NULL").to_string())
                        .collect(),
                ),
                _ => None,
            })
            .collect()),
        Err(e) => Err(e.as_db_error().map_or_else(
            || (String::new(), e.to_string()),
            |db| (db.code().code().to_string(), db.message().to_string()),
        )),
    }
}

/// Rows of `sql`, failing the test with the SQLSTATE on error.
async fn rows(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    rows_on(client, sql)
        .await
        .unwrap_or_else(|(code, message)| panic!("{sql}: {code} {message}"))
}

/// Create sequence `s` and collection `users` with one row, put `ssn` under
/// `mode` for `readwrite`, and connect as a `readwrite` reader.
async fn reader_under(
    srv: &TestServer,
    mode: &str,
) -> (tokio_postgres::Client, tokio::task::JoinHandle<()>) {
    srv.exec("CREATE SEQUENCE s").await.unwrap();
    srv.exec(
        "CREATE COLLECTION users (id BIGINT PRIMARY KEY, name TEXT, ssn TEXT) \
         WITH (engine = 'kv')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO users (id, name, ssn) VALUES (1, 'ali', '123-45-6789')")
        .await
        .unwrap();
    srv.exec(&format!("CREATE USER setop_reader PASSWORD '{PASSWORD}'"))
        .await
        .unwrap();
    srv.exec("GRANT ROLE readwrite TO setop_reader")
        .await
        .unwrap();
    srv.exec(&format!(
        "CREATE REDACTION POLICY users_ssn ON users FOR ROLE readwrite (ssn {mode})"
    ))
    .await
    .unwrap();
    srv.connect_as("setop_reader", PASSWORD).await.unwrap()
}

/// A plain SELECT's computed entry reads the mask. The same entry in every
/// set-operation branch reads it too, with no `42501`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_computed_entry_reads_the_masked_value() {
    let srv = TestServer::start().await;
    let (client, handle) = reader_under(&srv, "MASK '***'").await;

    let plain = rows(
        &client,
        "SELECT ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(plain, vec![vec!["***/1".to_string()]]);

    let union_all = rows(
        &client,
        "SELECT ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1 \
         UNION ALL SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(
        union_all,
        vec![vec!["***/2".to_string()], vec!["***/2".to_string()]]
    );

    let union = rows(
        &client,
        "SELECT ssn || '/' || currval('s') AS tag FROM users WHERE id = 1 \
         UNION SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(union, vec![vec!["***/2".to_string()]]);

    let intersect = rows(
        &client,
        "SELECT ssn || '/' || currval('s') AS tag FROM users WHERE id = 1 \
         INTERSECT SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(intersect, vec![vec!["***/2".to_string()]]);

    let except = rows(
        &client,
        "SELECT ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1 \
         EXCEPT SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert!(except.is_empty(), "EXCEPT of equal values: {except:?}");

    drop(client);
    handle.abort();
}

/// A hashed column passes through a branch masked once, and a computed
/// entry over it reads that same hash, as in a plain SELECT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hashed_column_is_masked_once_beside_a_branch_computed_entry() {
    let srv = TestServer::start().await;
    let (client, handle) = reader_under(&srv, "HASH").await;

    let plain = rows(
        &client,
        "SELECT ssn, ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1",
    )
    .await;
    let hash = plain[0][0].clone();
    assert_ne!(hash, "123-45-6789", "the plain SELECT must hash ssn");
    assert_eq!(plain[0][1], format!("{hash}/1"));

    let union_all = rows(
        &client,
        "SELECT ssn, ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1 \
         UNION ALL SELECT ssn, ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(
        union_all,
        vec![
            vec![hash.clone(), format!("{hash}/2")],
            vec![hash.clone(), format!("{hash}/2")],
        ]
    );

    drop(client);
    handle.abort();
}

/// A role no policy names reads the stored value in a branch entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unruled_requester_reads_the_stored_value_in_a_branch() {
    let srv = TestServer::start().await;
    let (client, handle) = reader_under(&srv, "MASK '***'").await;
    drop(client);
    handle.abort();

    let stored = srv
        .query_rows(
            "SELECT ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1 \
             UNION ALL SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
        )
        .await
        .unwrap();
    assert_eq!(
        stored,
        vec![
            vec!["123-45-6789/1".to_string()],
            vec!["123-45-6789/1".to_string()],
        ]
    );
}

/// A computed alias named like a redacted stored field keeps its computed
/// value in a branch, as in a plain SELECT, where the alias is written after
/// the mask.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_branch_alias_named_like_a_redacted_field_is_not_masked_again() {
    let srv = TestServer::start().await;
    let (client, handle) = reader_under(&srv, "MASK '***'").await;

    let plain = rows(
        &client,
        "SELECT ssn || '/' || nextval('s') AS ssn FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(plain, vec![vec!["***/1".to_string()]]);

    let union_all = rows(
        &client,
        "SELECT ssn || '/' || nextval('s') AS ssn FROM users WHERE id = 1 \
         UNION ALL SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    assert_eq!(
        union_all,
        vec![vec!["***/2".to_string()], vec!["***/2".to_string()]]
    );

    drop(client);
    handle.abort();
}

/// Every cell text of `sql`'s rows on `client`, in row order.
async fn cells(client: &tokio_postgres::Client, sql: &str) -> Vec<String> {
    rows(client, sql).await.into_iter().flatten().collect()
}

/// A cursor over a set operation reads the masked value in a branch entry
/// and in a plain projection, and raises no `42501`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_over_a_set_operation_reads_masked_values() {
    let srv = TestServer::start().await;
    let (client, handle) = reader_under(&srv, "MASK '***'").await;

    rows(
        &client,
        "DECLARE setop_cur CURSOR FOR \
         SELECT ssn || '/' || nextval('s') AS tag FROM users WHERE id = 1 \
         UNION ALL SELECT ssn || '/' || currval('s') FROM users WHERE id = 1",
    )
    .await;
    let fetched = cells(&client, "FETCH ALL FROM setop_cur").await;
    let tags = fetched.iter().filter(|cell| cell.contains("***/1")).count();
    assert_eq!(tags, 2, "both branch rows read the mask: {fetched:?}");
    assert!(
        fetched.iter().all(|cell| !cell.contains("123-45-6789")),
        "no stored value: {fetched:?}"
    );

    rows(
        &client,
        "DECLARE plain_cur CURSOR FOR SELECT name, ssn FROM users",
    )
    .await;
    let plain = cells(&client, "FETCH ALL FROM plain_cur").await;
    assert!(
        plain.iter().any(|cell| cell.contains("***")),
        "the cursor masks ssn: {plain:?}"
    );
    assert!(
        plain.iter().all(|cell| !cell.contains("123-45-6789")),
        "no stored value: {plain:?}"
    );

    drop(client);
    handle.abort();
}
