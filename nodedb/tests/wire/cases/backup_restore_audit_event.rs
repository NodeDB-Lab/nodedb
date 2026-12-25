// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for backup/restore audit events and tenant scoping
//! (including uniform refusals for foreign vs nonexistent tenant names).

use std::collections::HashMap;

use bytes::Bytes;
use futures::{SinkExt, StreamExt};

use crate::harness::TestServer;

const PW: &str = "Strong-Password-123!";
const DB_NAME: &str = "br_audit_db";
const DB_OBJECT: &str = "nightly/br_audit_db.ndbb";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn db_code_and_message(err: &tokio_postgres::Error) -> (String, String) {
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DbError, got: {err:?}"));
    (db.code().code().to_string(), db.message().to_string())
}

async fn audit_rows(server: &TestServer, event_type: &str) -> Vec<HashMap<String, String>> {
    server
        .query_named_rows(&format!(
            "SHOW AUDIT WHERE event_type = '{event_type}' LIMIT 100"
        ))
        .await
        .unwrap_or_else(|e| panic!("SHOW AUDIT {event_type}: {e}"))
}

async fn drain_copy_backup(client: &tokio_postgres::Client, target: &str) -> Vec<u8> {
    let stream = client
        .copy_out(&format!("COPY (BACKUP TENANT {target}) TO STDOUT"))
        .await
        .unwrap_or_else(|e| panic!("COPY BACKUP {target}: {e:?}"));
    let mut bytes = Vec::new();
    let mut stream = Box::pin(stream);
    while let Some(chunk) = stream.next().await {
        bytes.extend_from_slice(&chunk.unwrap_or_else(|e| panic!("chunk {target}: {e:?}")));
    }
    bytes
}

async fn push_copy_restore(client: &tokio_postgres::Client, clause: &str, envelope: Vec<u8>) {
    let sink = client
        .copy_in::<_, Bytes>(clause)
        .await
        .unwrap_or_else(|e| panic!("{clause}: {e:?}"));
    let mut sink = std::pin::pin!(sink);
    sink.as_mut()
        .send(Bytes::from(envelope))
        .await
        .unwrap_or_else(|e| panic!("send {clause}: {e:?}"));
    sink.as_mut()
        .finish()
        .await
        .unwrap_or_else(|e| panic!("finish {clause}: {e:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_and_restore_database_emit_audit_events() {
    let source = TestServer::start().await;
    exec(&source, &format!("CREATE DATABASE {DB_NAME}")).await;
    exec(&source, &format!("USE DATABASE {DB_NAME}")).await;
    exec(
        &source,
        "CREATE COLLECTION br_items (id TEXT PRIMARY KEY, qty INT) \
         WITH (engine='document_strict')",
    )
    .await;
    exec(
        &source,
        "INSERT INTO br_items (id, qty) VALUES ('item1', 7)",
    )
    .await;
    exec(&source, "USE DATABASE default").await;
    exec(
        &source,
        &format!(
            "BACKUP DATABASE {DB_NAME} TO '{}'",
            source.backup_uri(DB_OBJECT)
        ),
    )
    .await;

    let backed_up = audit_rows(&source, "database_backed_up").await;
    assert!(
        backed_up.iter().any(|r| {
            r.get("detail").is_some_and(|d| d.contains(DB_NAME))
                && r.get("database_id").is_some_and(|id| id != "0")
        }),
        "expected database_backed_up audit row for {DB_NAME}: {backed_up:?}"
    );
    let intents = audit_rows(&source, "action_intent").await;
    assert!(
        intents.iter().any(|r| r
            .get("detail")
            .is_some_and(|d| d.contains(&format!("BACKUP DATABASE {DB_NAME}")))),
        "expected action_intent audit row for BACKUP DATABASE: {intents:?}"
    );

    let target = TestServer::start().await;
    let from = source.backup_root().join(DB_OBJECT);
    let to = target.backup_root().join(DB_OBJECT);
    std::fs::create_dir_all(to.parent().expect("backup dir")).expect("mkdir");
    std::fs::copy(&from, &to).expect("copy backup file");

    // DRY RUN must not record database_restored.
    exec(
        &target,
        &format!(
            "RESTORE DATABASE {DB_NAME} FROM '{}' DRY RUN",
            target.backup_uri(DB_OBJECT)
        ),
    )
    .await;
    assert!(
        audit_rows(&target, "database_restored").await.is_empty(),
        "DRY RUN must not emit database_restored"
    );

    exec(
        &target,
        &format!(
            "RESTORE DATABASE {DB_NAME} FROM '{}'",
            target.backup_uri(DB_OBJECT)
        ),
    )
    .await;
    let restored = audit_rows(&target, "database_restored").await;
    assert!(
        restored.iter().any(|r| {
            r.get("detail").is_some_and(|d| d.contains(DB_NAME))
                && r.get("database_id").is_some_and(|id| id != "0")
        }),
        "expected database_restored audit row for {DB_NAME}: {restored:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_backup_restore_tenant_scoping_no_oracle_and_audit_events() {
    let server = TestServer::start().await;
    exec(&server, "CREATE TENANT alpha ID 2").await;
    exec(&server, "CREATE TENANT beta ID 3").await;
    exec(
        &server,
        &format!("CREATE USER bk_alpha WITH PASSWORD '{PW}' ROLE readwrite TENANT 2"),
    )
    .await;
    // Grant backup on both tenant 2 and tenant 3 to prove non-superusers remain
    // confined to their own tenant regardless of grants.
    exec(&server, "GRANT BACKUP ON TENANT 2 TO bk_alpha").await;
    exec(&server, "GRANT BACKUP ON TENANT 3 TO bk_alpha").await;

    exec(&server, "SET TENANT = 'alpha'").await;
    exec(
        &server,
        "CREATE COLLECTION a_docs (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
    )
    .await;
    exec(&server, "INSERT INTO a_docs (id) VALUES ('d1')").await;
    exec(&server, "RESET TENANT").await;

    let (bk, h_bk) = server
        .connect_as("bk_alpha", PW)
        .await
        .expect("connect bk_alpha");

    // Non-superuser foreign tenant vs unknown tenant must produce identical
    // refusals for both COPY BACKUP and COPY RESTORE (no enumeration oracle).
    let Err(err) = bk.copy_out("COPY (BACKUP TENANT beta) TO STDOUT").await else {
        panic!("foreign tenant backup must fail");
    };
    let b_foreign = db_code_and_message(&err);
    let Err(err) = bk
        .copy_out("COPY (BACKUP TENANT ghost_tenant_xyz) TO STDOUT")
        .await
    else {
        panic!("unknown tenant backup must fail");
    };
    let b_unknown = db_code_and_message(&err);
    assert_eq!(b_foreign.0, "42501");
    assert_eq!(b_foreign, b_unknown);

    let Err(err) = bk
        .simple_query("COPY tenant_restore(beta) FROM STDIN")
        .await
    else {
        panic!("foreign tenant restore must fail");
    };
    let r_foreign = db_code_and_message(&err);
    let Err(err) = bk
        .simple_query("COPY tenant_restore(ghost_tenant_xyz) FROM STDIN")
        .await
    else {
        panic!("unknown tenant restore must fail");
    };
    let r_unknown = db_code_and_message(&err);
    assert_eq!(r_foreign.0, "42501");
    assert_eq!(r_foreign, r_unknown);

    // Superuser receives 42704 on unknown tenant name.
    let Err(err) = server
        .client
        .copy_out("COPY (BACKUP TENANT ghost_tenant_xyz) TO STDOUT")
        .await
    else {
        panic!("superuser unknown tenant must return 42704");
    };
    let su_unknown = db_code_and_message(&err);
    assert_eq!(su_unknown.0, "42704");

    // Own-tenant backup by name succeeds and emits snapshot_begin / snapshot_end.
    let bytes = drain_copy_backup(&bk, "alpha").await;
    assert!(!bytes.is_empty());

    for event in ["snapshot_begin", "snapshot_end", "action_intent"] {
        let rows = audit_rows(&server, event).await;
        assert!(
            rows.iter()
                .any(|r| r.get("tenant_id").map(String::as_str) == Some("2")
                    && r.get("source").map(String::as_str) == Some("bk_alpha")),
            "expected {event} audit row for tenant 2 / bk_alpha: {rows:?}"
        );
    }

    // Purge collection, verify DRY RUN emits no restore_begin/restore_end,
    // then run live restore by name and verify audit events + restored data.
    exec(&server, "SET TENANT = 'alpha'").await;
    exec(&server, "DROP COLLECTION a_docs PURGE").await;
    exec(&server, "RESET TENANT").await;

    push_copy_restore(
        &bk,
        "COPY tenant_restore(alpha) FROM STDIN DRY RUN",
        bytes.clone(),
    )
    .await;
    assert!(
        audit_rows(&server, "restore_begin").await.is_empty(),
        "DRY RUN must not emit restore_begin"
    );
    assert!(
        audit_rows(&server, "restore_end").await.is_empty(),
        "DRY RUN must not emit restore_end"
    );

    push_copy_restore(&bk, "COPY tenant_restore(alpha) FROM STDIN", bytes).await;
    for event in ["restore_begin", "restore_end"] {
        let rows = audit_rows(&server, event).await;
        assert!(
            rows.iter()
                .any(|r| r.get("tenant_id").map(String::as_str) == Some("2")
                    && r.get("source").map(String::as_str) == Some("bk_alpha")),
            "expected {event} audit row for tenant 2 / bk_alpha: {rows:?}"
        );
    }

    exec(&server, "SET TENANT = 'alpha'").await;
    let restored_count = server
        .query_text("SELECT COUNT(*) FROM a_docs")
        .await
        .expect("count restored a_docs");
    assert_eq!(restored_count, vec!["1"]);
    exec(&server, "RESET TENANT").await;

    drop(bk);
    h_bk.abort();
}
