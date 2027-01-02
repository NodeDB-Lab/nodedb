// SPDX-License-Identifier: BUSL-1.1

//! Timeseries `INSERT` with `INTERVAL` literals stores the row and renders
//! PostgreSQL interval text instead of rejecting the row as a type mismatch.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn timeseries_insert_keeps_interval_rows() {
    let server = TestServer::start().await;

    for (name, col_type) in [
        ("ts_iv_interval", "INTERVAL"),
        ("ts_iv_duration", "DURATION"),
    ] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (ts TIMESTAMP TIME_KEY, id INT, dur {col_type}) \
                 WITH (engine='timeseries')"
            ))
            .await
            .expect("create timeseries collection");

        server
            .exec(&format!(
                "INSERT INTO {name} (ts, id, dur) VALUES \
                 ('2024-01-01 00:01:00', 1, INTERVAL '2 hours'), \
                 ('2024-01-01 00:02:00', 2, -INTERVAL '30 minutes'), \
                 ('2024-01-01 00:03:00', 3, INTERVAL '1 hour' * 3)"
            ))
            .await
            .expect("insert interval values");

        let rows = server
            .query_rows(&format!("SELECT id, dur FROM {name} ORDER BY id"))
            .await
            .expect("select rows");
        assert_eq!(
            rows,
            vec![
                vec!["1", "02:00:00"],
                vec!["2", "-00:30:00"],
                vec!["3", "03:00:00"],
            ],
            "{name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duration_columns_roundtrip_interval_literals() {
    let server = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "kv"] {
        let name = format!("dur_rt_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (id INT PRIMARY KEY, d DURATION) WITH (engine='{engine}')"
            ))
            .await
            .expect("create collection");
        server
            .exec(&format!(
                "INSERT INTO {name} (id, d) VALUES (1, INTERVAL '1 hour'), (2, '2 hours'::interval)"
            ))
            .await
            .expect("insert durations");

        let rows = server
            .query_rows(&format!("SELECT id, d FROM {name} ORDER BY id"))
            .await
            .expect("select durations");
        assert_eq!(
            rows,
            vec![vec!["1", "01:00:00"], vec!["2", "02:00:00"]],
            "{engine}"
        );
    }

    for engine in ["document_strict", "kv"] {
        let name = format!("dur_rt_{engine}");
        let matched = server
            .query_rows(&format!(
                "SELECT id FROM {name} WHERE d = INTERVAL '1 hour'"
            ))
            .await
            .expect("filter by interval");
        assert_eq!(matched, vec![vec!["1"]], "{engine}");
    }
}
