// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `greatest`, `least`, `coalesce`, `nullif`, and `CASE`
//! coerce untyped text literals against a `TIMESTAMP` / `TIMESTAMPTZ` column
//! at plan time and return formatted timestamps rather than raw text.

use crate::harness::TestServer;

/// The instant a cell names, in one spelling. A function result is announced
/// as text and prints ISO 8601, a column prints the PostgreSQL form.
fn instants(cells: Vec<String>) -> Vec<String> {
    cells
        .into_iter()
        .map(|cell| {
            cell.replace('T', " ")
                .trim_end_matches("+00")
                .trim_end_matches(".000000Z")
                .to_string()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_exprs_coerce_text_literal_to_timestamp_column_type() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION ts_cond (id INT PRIMARY KEY, a TIMESTAMP, z TIMESTAMPTZ) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create collection");
    srv.exec(
        "INSERT INTO ts_cond (id, a, z) VALUES \
         (1, '2023-06-01 12:00:00', '2023-06-01 12:00:00+00'), \
         (2, '2024-01-01 00:00:00', '2024-01-01 00:00:00+00'), \
         (3, NULL, NULL)",
    )
    .await
    .expect("insert rows");

    let greatest = srv
        .query_text("SELECT greatest(a, '2024-01-01') FROM ts_cond ORDER BY id")
        .await
        .expect("greatest");
    assert_eq!(
        instants(greatest),
        vec![
            "2024-01-01 00:00:00",
            "2024-01-01 00:00:00",
            "2024-01-01 00:00:00",
        ]
    );

    let least = srv
        .query_text("SELECT least(a, '2023-01-01') FROM ts_cond ORDER BY id")
        .await
        .expect("least");
    assert_eq!(
        instants(least),
        vec![
            "2023-01-01 00:00:00",
            "2023-01-01 00:00:00",
            "2023-01-01 00:00:00",
        ]
    );

    let coalesce = srv
        .query_text("SELECT coalesce(a, '2024-01-01') FROM ts_cond ORDER BY id")
        .await
        .expect("coalesce");
    assert_eq!(
        instants(coalesce),
        vec![
            "2023-06-01 12:00:00",
            "2024-01-01 00:00:00",
            "2024-01-01 00:00:00",
        ]
    );

    let nullif_rows = srv
        .query_text("SELECT nullif('2024-01-01', a) FROM ts_cond ORDER BY id")
        .await
        .expect("nullif");
    assert_eq!(
        instants(nullif_rows),
        vec!["2024-01-01 00:00:00", "", "2024-01-01 00:00:00"]
    );

    let case_rows = srv
        .query_text("SELECT CASE WHEN id = 1 THEN a ELSE '2024-01-01' END FROM ts_cond ORDER BY id")
        .await
        .expect("case");
    assert_eq!(
        instants(case_rows),
        vec![
            "2023-06-01 12:00:00",
            "2024-01-01 00:00:00",
            "2024-01-01 00:00:00",
        ]
    );

    let greatest_tz = srv
        .query_text("SELECT greatest(z, '2024-01-01 00:00:00+00') FROM ts_cond WHERE id = 1")
        .await
        .expect("greatest timestamptz");
    assert_eq!(instants(greatest_tz), vec!["2024-01-01 00:00:00"]);
}
