// SPDX-License-Identifier: BUSL-1.1

//! `DURATION` columns keep their typed `Value::Duration` representation across
//! all four engines and DML routes:
//! - `document_strict`: `MERGE` and `UPDATE ... FROM` source-side duration
//!   arithmetic and predicates (`MaterializeScan` relational row encoding).
//! - `document_schemaless`: declared `DURATION` maps to `SqlDataType::Duration`,
//!   persists typed values on insert/literal update/upsert, and supports
//!   `dur + INTERVAL` and `WHERE dur >= INTERVAL`.
//! - `columnar`: `ColumnType::time_cell` reads `DURATION` back as
//!   `Value::Duration` (not raw microsecond integers) for reads, predicates,
//!   updates, and `ON CONFLICT DO UPDATE`.
//! - `kv`: `ON CONFLICT DO UPDATE` coerces `EXCLUDED.dur` before evaluating
//!   `ts + EXCLUDED.dur` and `dur + EXCLUDED.dur`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duration_dml_preserves_type_across_strict_schemaless_columnar_and_kv() {
    let srv = TestServer::start().await;

    // 1. document_strict: MERGE and UPDATE ... FROM reading source-side DURATION.
    for sql in [
        "CREATE COLLECTION dur_st_t (id TEXT PRIMARY KEY, ts TIMESTAMP, dur DURATION) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION dur_st_s (id TEXT PRIMARY KEY, dur DURATION) \
         WITH (engine='document_strict')",
        "INSERT INTO dur_st_t (id, ts, dur) VALUES \
         ('r1', TIMESTAMP '2024-01-01 02:00:00', INTERVAL '30 minutes'), \
         ('r2', TIMESTAMP '2024-01-01 14:00:00', INTERVAL '1 hour')",
        "INSERT INTO dur_st_s (id, dur) VALUES \
         ('r1', INTERVAL '45 minutes'), \
         ('r2', INTERVAL '2 hours')",
        "UPDATE dur_st_t AS t SET ts = t.ts + s.dur, dur = t.dur + s.dur \
         FROM dur_st_s AS s WHERE t.id = s.id",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows = srv
        .query_rows("SELECT id, ts, dur FROM dur_st_t ORDER BY id")
        .await
        .expect("select strict after update from");
    assert_eq!(
        rows,
        [
            ["r1", "2024-01-01 02:45:00", "01:15:00"],
            ["r2", "2024-01-01 16:00:00", "03:00:00"],
        ]
    );
    srv.exec(
        "MERGE INTO dur_st_t AS t USING dur_st_s AS s ON t.id = s.id \
         WHEN MATCHED AND s.dur >= INTERVAL '2 hours' THEN DELETE \
         WHEN MATCHED THEN UPDATE SET ts = t.ts + s.dur, dur = t.dur + s.dur",
    )
    .await
    .expect("strict merge with source duration");
    let rows = srv
        .query_rows("SELECT id, ts, dur FROM dur_st_t ORDER BY id")
        .await
        .expect("select strict after merge");
    assert_eq!(rows, [["r1", "2024-01-01 03:30:00", "02:00:00"]]);

    // 2. document_schemaless and columnar: declared DURATION arithmetic,
    //    predicates, literal update, and ON CONFLICT DO UPDATE.
    for (prefix, engine) in [("dur_sl", "document_schemaless"), ("dur_col", "columnar")] {
        for sql in [
            format!(
                "CREATE COLLECTION {prefix} (id TEXT PRIMARY KEY, ts TIMESTAMP, dur DURATION) \
                 WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {prefix} (id, ts, dur) VALUES \
                 ('r1', TIMESTAMP '2024-01-01 02:00:00', INTERVAL '30 minutes'), \
                 ('r2', TIMESTAMP '2024-01-01 14:00:00', INTERVAL '1 hour')"
            ),
            format!("UPDATE {prefix} SET dur = INTERVAL '2 hours' WHERE id = 'r2'"),
            format!(
                "UPDATE {prefix} SET ts = ts + INTERVAL '1 hour', dur = dur + INTERVAL '15 minutes' \
                 WHERE dur >= INTERVAL '1 hour'"
            ),
            format!(
                "INSERT INTO {prefix} (id, ts, dur) VALUES \
                 ('r1', TIMESTAMP '2024-01-01 00:00:00', INTERVAL '45 minutes') \
                 ON CONFLICT (id) DO UPDATE SET ts = {prefix}.ts + EXCLUDED.dur, \
                 dur = {prefix}.dur + EXCLUDED.dur"
            ),
        ] {
            srv.exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let rows = srv
            .query_rows(&format!("SELECT id, ts, dur FROM {prefix} ORDER BY id"))
            .await
            .expect("select schemaless/columnar");
        assert_eq!(
            rows,
            [
                ["r1", "2024-01-01 02:45:00", "01:15:00"],
                ["r2", "2024-01-01 15:00:00", "02:15:00"],
            ],
            "engine {engine}"
        );
    }

    // 3. kv: ON CONFLICT DO UPDATE with EXCLUDED.dur in autocommit and BEGIN..COMMIT.
    for sql in [
        "CREATE COLLECTION dur_kv (id TEXT PRIMARY KEY, ts TIMESTAMP, dur DURATION) \
         WITH (engine='kv')",
        "INSERT INTO dur_kv (id, ts, dur) VALUES \
         ('r1', TIMESTAMP '2024-01-01 02:00:00', INTERVAL '30 minutes'), \
         ('r2', TIMESTAMP '2024-01-01 14:00:00', INTERVAL '1 hour')",
        "INSERT INTO dur_kv (id, ts, dur) VALUES \
         ('r1', TIMESTAMP '2024-01-01 00:00:00', INTERVAL '45 minutes') \
         ON CONFLICT (id) DO UPDATE SET ts = dur_kv.ts + EXCLUDED.dur, \
         dur = dur_kv.dur + EXCLUDED.dur",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    srv.exec("BEGIN").await.expect("begin kv");
    srv.exec(
        "INSERT INTO dur_kv (id, ts, dur) VALUES \
         ('r2', TIMESTAMP '2024-01-01 00:00:00', INTERVAL '30 minutes') \
         ON CONFLICT (id) DO UPDATE SET ts = dur_kv.ts + EXCLUDED.dur, \
         dur = dur_kv.dur + EXCLUDED.dur",
    )
    .await
    .expect("kv txn conflict expr");
    srv.exec("COMMIT").await.expect("commit kv");
    let rows = srv
        .query_rows("SELECT id, ts, dur FROM dur_kv ORDER BY id")
        .await
        .expect("select kv");
    assert_eq!(
        rows,
        [
            ["r1", "2024-01-01 02:45:00", "01:15:00"],
            ["r2", "2024-01-01 14:30:00", "01:30:00"],
        ]
    );
}
