// SPDX-License-Identifier: BUSL-1.1

//! Alternate spellings of equal `UUID`, `BYTEA`, and `DURATION` primary keys
//! share one canonical key across insert uniqueness, point lookups, updates,
//! and deletes on every engine that supports the key type.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uuid_and_bytea_primary_keys_canonicalize_across_engines() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let u_tab = format!("tpk_u_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {u_tab} (id UUID PRIMARY KEY, v INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {u_tab}: {e}"));
        srv.exec(&format!(
            "INSERT INTO {u_tab} (id, v) VALUES ('550E8400-E29B-41D4-A716-446655440000', 1)"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert upper uuid {u_tab}: {e}"));
        srv.expect_error(
            &format!(
                "INSERT INTO {u_tab} (id, v) VALUES ('550e8400-e29b-41d4-a716-446655440000', 2)"
            ),
            "23505",
        )
        .await;
        srv.expect_error(
            &format!("INSERT INTO {u_tab} (id, v) VALUES ('550e8400e29b41d4a716446655440000', 3)"),
            "23505",
        )
        .await;
        for spelling in [
            "550e8400-e29b-41d4-a716-446655440000",
            "550E8400-E29B-41D4-A716-446655440000",
        ] {
            let rows = srv
                .query_rows(&format!("SELECT v FROM {u_tab} WHERE id = '{spelling}'"))
                .await
                .unwrap_or_else(|e| panic!("select {u_tab} {spelling}: {e}"));
            assert_eq!(rows, vec![vec!["1".to_string()]], "{u_tab} {spelling}");
        }
        srv.exec(&format!(
            "UPDATE {u_tab} SET v = 99 WHERE id = '550e8400-e29b-41d4-a716-446655440000'"
        ))
        .await
        .unwrap_or_else(|e| panic!("update {u_tab}: {e}"));
        let updated = srv
            .query_rows(&format!(
                "SELECT v FROM {u_tab} WHERE id = '550E8400-E29B-41D4-A716-446655440000'"
            ))
            .await
            .expect("select updated");
        assert_eq!(updated, vec![vec!["99".to_string()]], "{u_tab}");
        srv.exec(&format!(
            "DELETE FROM {u_tab} WHERE id = '550E8400-E29B-41D4-A716-446655440000'"
        ))
        .await
        .unwrap_or_else(|e| panic!("delete {u_tab}: {e}"));
        let after = srv
            .query_rows(&format!("SELECT v FROM {u_tab}"))
            .await
            .expect("select after delete");
        assert!(after.is_empty(), "{u_tab} after delete: {after:?}");

        let b_tab = format!("tpk_b_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {b_tab} (id BYTEA PRIMARY KEY, v INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {b_tab}: {e}"));
        srv.exec(&format!(
            "INSERT INTO {b_tab} (id, v) VALUES ('\\x0A0B', 1)"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert bytea {b_tab}: {e}"));
        srv.expect_error(
            &format!("INSERT INTO {b_tab} (id, v) VALUES ('\\x0a0b', 2)"),
            "23505",
        )
        .await;
        for spelling in ["\\x0a0b", "\\x0A0B"] {
            let rows = srv
                .query_rows(&format!("SELECT v FROM {b_tab} WHERE id = '{spelling}'"))
                .await
                .unwrap_or_else(|e| panic!("select {b_tab} {spelling}: {e}"));
            assert_eq!(rows, vec![vec!["1".to_string()]], "{b_tab} {spelling}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duration_primary_keys_canonicalize_across_engines() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar"] {
        let d_tab = format!("tpk_d_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {d_tab} (id DURATION PRIMARY KEY, v INT) WITH (engine='{engine}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {d_tab}: {e}"));
        srv.exec(&format!(
            "INSERT INTO {d_tab} (id, v) VALUES (INTERVAL '60 minutes', 1)"
        ))
        .await
        .unwrap_or_else(|e| panic!("insert duration {d_tab}: {e}"));
        srv.expect_error(
            &format!("INSERT INTO {d_tab} (id, v) VALUES ('1 hour', 2)"),
            "23505",
        )
        .await;
        for pred in ["'01:00:00'", "'1 hour'", "INTERVAL '3600 seconds'"] {
            let rows = srv
                .query_rows(&format!("SELECT v FROM {d_tab} WHERE id = {pred}"))
                .await
                .unwrap_or_else(|e| panic!("select {d_tab} {pred}: {e}"));
            assert_eq!(rows, vec![vec!["1".to_string()]], "{d_tab} {pred}");
        }
    }
}
