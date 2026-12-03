// SPDX-License-Identifier: BUSL-1.1

//! End-to-end wire tests for heterogeneous multi-row object-literal DML.
//!
//! Covers omitted `DEFAULT` preservation, `UPSERT` untouched-field preservation,
//! `RETURNING` refusal, and autocommit rollback across split batches.

use crate::harness::TestServer;

async fn refused_sqlstate(server: &TestServer, sql: &str) -> (String, String) {
    match server.client.simple_query(sql).await {
        Ok(_) => panic!("expected refusal for: {sql}"),
        Err(err) => {
            let db = err
                .as_db_error()
                .unwrap_or_else(|| panic!("expected DbError for `{sql}`, got {err:?}"));
            (db.code().code().to_owned(), db.message().to_owned())
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_insert_preserves_declared_defaults() {
    let server = TestServer::start().await;

    for (name, engine, key_type) in [
        ("het_def_strict", "document_strict", "TEXT"),
        ("het_def_col", "columnar", "TEXT"),
        ("het_def_loose", "document_schemaless", "STRING"),
    ] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (\
                    id {key_type} PRIMARY KEY, \
                    tag TEXT DEFAULT 'pending', \
                    n INT DEFAULT 7\
                 ) WITH (engine='{engine}')"
            ))
            .await
            .unwrap();

        server
            .exec(&format!(
                "INSERT INTO {name} [{{\
                    id: 'a', tag: 'custom'\
                 }}, {{\
                    id: 'b', n: 9\
                 }}, {{\
                    id: 'c'\
                 }}]"
            ))
            .await
            .unwrap();

        let rows = server
            .query_rows(&format!("SELECT id, tag, n FROM {name} ORDER BY id"))
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![
                vec!["a".to_string(), "custom".to_string(), "7".to_string()],
                vec!["b".to_string(), "pending".to_string(), "9".to_string()],
                vec!["c".to_string(), "pending".to_string(), "7".to_string()],
            ],
            "{name}: omitted keys must take declared defaults"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_upsert_preserves_untouched_fields() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION het_ups").await.unwrap();
    server
        .exec("INSERT INTO het_ups [{ id: 'a', x: 1, y: 10 }, { id: 'b', x: 2, y: 20 }]")
        .await
        .unwrap();

    server
        .exec("UPSERT INTO het_ups [{ id: 'a', x: 100 }, { id: 'b', y: 200 }]")
        .await
        .unwrap();

    let rows = server
        .query_rows("SELECT id, x, y FROM het_ups ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            vec!["a".to_string(), "100".to_string(), "10".to_string()],
            vec!["b".to_string(), "2".to_string(), "200".to_string()],
        ],
        "heterogeneous UPSERT must leave omitted stored fields unchanged"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_insert_and_upsert_with_returning_are_refused() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION het_ret (id TEXT PRIMARY KEY, x INT, y INT)")
        .await
        .unwrap();

    for sql in [
        "INSERT INTO het_ret [{ id: 'a', x: 1 }, { id: 'b', y: 2 }] RETURNING id",
        "UPSERT INTO het_ret [{ id: 'a', x: 1 }, { id: 'b', y: 2 }] RETURNING id",
    ] {
        let (code, msg) = refused_sqlstate(&server, sql).await;
        assert_eq!(code, "0A000", "{sql}: {msg}");
        assert!(msg.contains("same keys"), "{sql}: {msg}");
    }

    assert!(
        server
            .query_rows("SELECT id FROM het_ret")
            .await
            .unwrap()
            .is_empty(),
        "refused RETURNING statement must write nothing"
    );

    let returned = server
        .query_text("INSERT INTO het_ret [{ id: 'c', x: 3 }, { id: 'd', x: 4 }] RETURNING id")
        .await
        .unwrap();
    assert_eq!(returned, vec!["c".to_string(), "d".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heterogeneous_autocommit_failure_in_later_batch_rolls_back_earlier_batches() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION het_atom").await.unwrap();
    server
        .exec("INSERT INTO het_atom { id: 'keep', x: 0 }")
        .await
        .unwrap();

    let (code, msg) = refused_sqlstate(
        &server,
        "INSERT INTO het_atom [{ id: 'a', x: 1 }, { id: 'b', y: 2 }, { id: 'keep', z: 3 }]",
    )
    .await;
    assert_eq!(code, "23505", "stored key conflict: {msg}");

    let (code, msg) = refused_sqlstate(
        &server,
        "INSERT INTO het_atom [{ id: 'c', x: 1 }, { id: 'c', y: 2 }]",
    )
    .await;
    assert_eq!(code, "23505", "in-statement key conflict: {msg}");

    assert_eq!(
        server
            .query_text("SELECT id FROM het_atom ORDER BY id")
            .await
            .unwrap(),
        vec!["keep".to_string()],
        "earlier batches must roll back when a later batch fails"
    );

    server
        .exec("CREATE COLLECTION het_atom_strict (id TEXT PRIMARY KEY, x INT, y INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    let (code, msg) = refused_sqlstate(
        &server,
        "INSERT INTO het_atom_strict [{ id: 'a', x: 1 }, { id: 'b', y: 'bad' }]",
    )
    .await;
    assert_eq!(code, "22P02", "type mismatch in batch 2: {msg}");
    assert!(
        server
            .query_text("SELECT id FROM het_atom_strict")
            .await
            .unwrap()
            .is_empty()
    );

    server
        .exec("INSERT INTO het_atom_strict { id: 'a', x: 1, y: 10 }")
        .await
        .unwrap();
    let (code, msg) = refused_sqlstate(
        &server,
        "UPSERT INTO het_atom_strict [{ id: 'a', x: 99 }, { id: 'b', y: 'bad' }]",
    )
    .await;
    assert_eq!(code, "22P02", "upsert batch 2 type mismatch: {msg}");
    assert_eq!(
        server
            .query_rows("SELECT id, x, y FROM het_atom_strict ORDER BY id")
            .await
            .unwrap(),
        vec![vec!["a".to_string(), "1".to_string(), "10".to_string()]],
        "earlier upsert batch must roll back when batch 2 fails"
    );
}
