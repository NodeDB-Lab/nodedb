// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying PostgreSQL text rendering of `INTERVAL` literals and
//! timestamp arrays coerced into `TEXT` columns or selected directly.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interval_literals_and_timestamp_arrays_format_as_pg_text() {
    let server = TestServer::start().await;

    assert_eq!(
        server
            .query_rows("SELECT INTERVAL '2 hours', (INTERVAL '2 hours')::text")
            .await
            .expect("select interval"),
        vec![vec!["02:00:00".to_string(), "02:00:00".to_string()]]
    );

    assert_eq!(
        server
            .query_rows(
                "SELECT ARRAY[TIMESTAMP '2024-01-01 00:00:00', TIMESTAMP '2024-01-01 05:30:00.250000']"
            )
            .await
            .expect("select timestamp array"),
        vec![vec![
            r#"{"2024-01-01 00:00:00","2024-01-01 05:30:00.25"}"#.to_string()
        ]]
    );

    for engine in ["document_strict", "columnar"] {
        let tbl = format!("arr_ts_text_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {tbl} (id INT PRIMARY KEY, s TEXT) WITH (engine = '{engine}')"
            ))
            .await
            .expect("create");
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, s) VALUES \
                 (1, ARRAY[TIMESTAMP '2024-01-01 00:00:00']), \
                 (2, ARRAY[TIMESTAMPTZ '2024-01-01 00:00:00+00'])"
            ))
            .await
            .expect("insert");
        let rows = server
            .query_rows(&format!("SELECT id, s FROM {tbl} ORDER BY id"))
            .await
            .expect("select");
        assert_eq!(
            rows,
            vec![
                vec!["1".to_string(), r#"{"2024-01-01 00:00:00"}"#.to_string()],
                vec!["2".to_string(), r#"{"2024-01-01 00:00:00+00"}"#.to_string()],
            ],
            "{engine}"
        );
    }
}
