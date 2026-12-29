// SPDX-License-Identifier: BUSL-1.1

//! A duration has one exact key text: index entries, primary keys and
//! `time_bucket` never read two different durations as one.

use crate::harness::TestServer;

async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_tells_apart_durations_below_one_second() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION laps (id INT PRIMARY KEY, d DURATION) WITH (engine='document_strict')",
        "CREATE UNIQUE INDEX laps_d ON laps (d)",
        "INSERT INTO laps (id, d) VALUES (1, INTERVAL '1 second'), (2, INTERVAL '00:00:01.5')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for (text, id) in [("1 second", "1"), ("00:00:01.5", "2")] {
        let sql = format!("SELECT id FROM laps WHERE d = INTERVAL '{text}'");
        assert_eq!(rows(&server, &sql).await, [id], "{sql}");
    }
    server
        .expect_error(
            "INSERT INTO laps (id, d) VALUES (3, INTERVAL '1500 ms')",
            "23505",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copied_duration_key_is_the_key_an_insert_wrote() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION k1 (d DURATION PRIMARY KEY, v INT) WITH (engine='document_strict')",
        "CREATE COLLECTION k2 (id INT PRIMARY KEY, d DURATION) WITH (engine='document_strict')",
        "INSERT INTO k1 (d, v) VALUES (INTERVAL '1 hour', 1)",
        "INSERT INTO k2 (id, d) VALUES (1, INTERVAL '1 hour')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    server
        .expect_error("INSERT INTO k1 (d, v) SELECT d, 2 AS v FROM k2", "23505")
        .await;
    assert_eq!(rows(&server, "SELECT d, v FROM k1").await, ["01:00:00|1"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bucket_of_epoch_numbers_is_a_number_in_a_derived_table() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION ev (id INT PRIMARY KEY, ms BIGINT) WITH (engine='document_strict')",
        "INSERT INTO ev (id, ms) VALUES (1, 3600001), (2, 3700000), (3, 7200001)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let derived = "(SELECT id, time_bucket('1 hour', ms) AS b FROM ev) q";
    assert_eq!(
        rows(
            &server,
            &format!("SELECT id FROM {derived} WHERE b = 3600000 ORDER BY id")
        )
        .await,
        ["1", "2"]
    );
    server
        .expect_error("SELECT ms + INTERVAL '1 hour' FROM ev", "42883")
        .await;
}

/// `INTERVAL` names the duration type in a column list, as in PostgreSQL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interval_column_is_a_duration_column() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("iv_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, d INTERVAL) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, d) VALUES (1, INTERVAL '90 minutes'), (2, '2 hours')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            rows(
                &server,
                &format!("SELECT d, d + INTERVAL '1 hour' FROM {t} ORDER BY d")
            )
            .await,
            ["01:30:00|02:30:00", "02:00:00|03:00:00"],
            "{engine}"
        );
        server
            .expect_error(
                &format!("INSERT INTO {t} (id, d) VALUES (3, 'no interval')"),
                "22P02",
            )
            .await;
    }
}
