// SPDX-License-Identifier: BUSL-1.1

//! `AS OF SYSTEM TIME NULL` on a bitemporal document collection shows each
//! delete version as a row: the cells of the version it closes, the
//! document's key among them, its own `_ts_system`, and an empty valid
//! interval (`_ts_valid_from = _ts_valid_until`), the convention a bitemporal
//! columnar tombstone follows. A current read finds no row for the deleted
//! document. Strict and schemaless alike.

use crate::harness::TestServer;

async fn audit_shows_the_delete_version(engine: &str, coll: &str) {
    let srv = TestServer::start().await;
    srv.exec(&format!(
        "CREATE COLLECTION {coll} (id STRING PRIMARY KEY, value STRING) \
         WITH (engine='{engine}', bitemporal=true)"
    ))
    .await
    .unwrap_or_else(|e| panic!("create {engine} collection: {e}"));
    srv.exec(&format!(
        "INSERT INTO {coll} (id, value) VALUES ('r1', 'hello')"
    ))
    .await
    .expect("insert row");
    srv.exec(&format!("DELETE FROM {coll} WHERE id = 'r1'"))
        .await
        .expect("delete row");

    let current = srv
        .query_named_rows(&format!("SELECT * FROM {coll}"))
        .await
        .expect("current read");
    assert!(
        current.is_empty(),
        "{engine}: a current read finds no row: {current:?}"
    );

    let rows = srv
        .query_named_rows(&format!("SELECT * FROM {coll} AS OF SYSTEM TIME NULL"))
        .await
        .expect("audit-log read");
    assert_eq!(
        rows.len(),
        2,
        "{engine}: the version and its delete: {rows:?}"
    );
    let empty_interval = |row: &std::collections::HashMap<String, String>| {
        row.get("_ts_valid_from").is_some()
            && row.get("_ts_valid_from") == row.get("_ts_valid_until")
    };
    let deletes: Vec<_> = rows.iter().filter(|row| empty_interval(row)).collect();
    assert_eq!(deletes.len(), 1, "{engine}: one delete version: {rows:?}");
    let delete = deletes[0];
    assert_eq!(
        delete.get("id").map(String::as_str),
        Some("r1"),
        "{engine}: the delete version carries the document's key: {delete:?}"
    );
    assert_eq!(
        delete.get("value").map(String::as_str),
        Some("hello"),
        "{engine}: the delete version repeats the cells of the version it closes: {delete:?}"
    );
    assert_eq!(
        delete.get("_ts_valid_from").map(String::as_str),
        Some(i64::MIN.to_string().as_str()),
        "{engine}: the empty interval is i64::MIN on both bounds: {delete:?}"
    );
    let live = rows
        .iter()
        .find(|row| !empty_interval(row))
        .expect("the live version");
    assert_eq!(live.get("value").map(String::as_str), Some("hello"));
    let stamp = |row: &std::collections::HashMap<String, String>| -> i64 {
        row.get("_ts_system")
            .and_then(|ts| ts.parse().ok())
            .unwrap_or_else(|| panic!("{engine}: no _ts_system: {row:?}"))
    };
    assert!(
        stamp(delete) >= stamp(live),
        "{engine}: the delete stamps at or after the version it closes"
    );

    // A read at the live version's cut returns the row, never the delete.
    let at = srv
        .query_named_rows(&format!(
            "SELECT * FROM {coll} AS OF SYSTEM TIME {}",
            stamp(live)
        ))
        .await
        .expect("read at a cut");
    assert!(
        at.iter().all(|row| !empty_interval(row)),
        "{engine}: a read at a cut emits no delete version: {at:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_audit_log_shows_delete_versions() {
    audit_shows_the_delete_version("document_schemaless", "bt_audit_del_sl").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_audit_log_shows_delete_versions() {
    audit_shows_the_delete_version("document_strict", "bt_audit_del_st").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_versions_where_filters_on_injected_temporal_columns() {
    let srv = TestServer::start().await;
    for (engine, coll) in [
        ("document_strict", "bt_audit_where_st"),
        ("document_schemaless", "bt_audit_where_sl"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, v INT) \
             WITH (engine='{engine}', bitemporal=true)"
        ))
        .await
        .expect("create bitemporal collection");
        srv.exec(&format!("INSERT INTO {coll} (id, v) VALUES ('a', 1)"))
            .await
            .expect("insert");
        srv.exec(&format!("DELETE FROM {coll} WHERE id = 'a'"))
            .await
            .expect("delete");

        let deletes = srv
            .query_text(&format!(
                "SELECT count(*) FROM {coll} WHERE _ts_valid_from = _ts_valid_until \
                 AS OF SYSTEM TIME NULL"
            ))
            .await
            .expect("count deletes");
        assert_eq!(deletes, vec!["1"], "{engine}: delete version count");

        let live = srv
            .query_text(&format!(
                "SELECT count(*) FROM {coll} WHERE _ts_valid_from < _ts_valid_until \
                 AS OF SYSTEM TIME NULL"
            ))
            .await
            .expect("count live");
        assert_eq!(live, vec!["1"], "{engine}: live version count");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_versions_rls_hides_rows_before_temporal_where_and_limit() {
    let srv = TestServer::start().await;
    let pw = "bt-audit-rls-secret";
    srv.create_user("alice", pw, "readwrite").await;
    srv.create_user("bob", pw, "readwrite").await;

    for (engine, coll) in [
        ("document_strict", "bt_audit_rls_st"),
        ("document_schemaless", "bt_audit_rls_sl"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {coll} (id TEXT PRIMARY KEY, owner TEXT, v INT) \
             WITH (engine='{engine}', bitemporal=true)"
        ))
        .await
        .expect("create bitemporal collection");
        srv.exec(&format!(
            "INSERT INTO {coll} (id, owner, v) VALUES \
             ('a_bob', 'bob', 1), ('z_alice', 'alice', 2)"
        ))
        .await
        .expect("insert");
        srv.exec(&format!("DELETE FROM {coll} WHERE id = 'a_bob'"))
            .await
            .expect("delete bob");
        srv.exec(&format!("DELETE FROM {coll} WHERE id = 'z_alice'"))
            .await
            .expect("delete alice");
        srv.exec(&format!(
            "CREATE RLS POLICY {coll}_owner ON {coll} FOR READ USING (owner = $auth.username)"
        ))
        .await
        .expect("create RLS policy");

        let (alice_client, handle) = srv.connect_as("alice", pw).await.expect("connect alice");
        let query_col0 = |sql: String| {
            let client = &alice_client;
            async move {
                let msgs = client.simple_query(&sql).await.expect("alice query");
                msgs.into_iter()
                    .filter_map(|m| match m {
                        tokio_postgres::SimpleQueryMessage::Row(r) => {
                            Some(r.get(0).unwrap_or("").to_string())
                        }
                        _ => None,
                    })
                    .collect::<Vec<_>>()
            }
        };

        let del_limit = query_col0(format!(
            "SELECT id FROM {coll} WHERE _ts_valid_from = _ts_valid_until \
             AS OF SYSTEM TIME NULL LIMIT 1"
        ))
        .await;
        assert_eq!(
            del_limit,
            vec!["z_alice"],
            "{engine}: hidden bob delete must not consume LIMIT 1"
        );

        let live_limit = query_col0(format!(
            "SELECT id FROM {coll} WHERE _ts_valid_from < _ts_valid_until \
             AS OF SYSTEM TIME NULL LIMIT 1"
        ))
        .await;
        assert_eq!(
            live_limit,
            vec!["z_alice"],
            "{engine}: hidden bob live version must not consume LIMIT 1"
        );

        let del_count = query_col0(format!(
            "SELECT count(*) FROM {coll} WHERE _ts_valid_from = _ts_valid_until \
             AS OF SYSTEM TIME NULL"
        ))
        .await;
        assert_eq!(
            del_count,
            vec!["1"],
            "{engine}: alice sees only her own delete version"
        );

        drop(alice_client);
        handle.abort();
    }
}
