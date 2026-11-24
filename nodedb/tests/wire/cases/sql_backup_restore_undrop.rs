// SPDX-License-Identifier: BUSL-1.1

//! A backup taken while a collection is soft-dropped restores that
//! collection's rows, and UNDROP brings them back.
//!
//! The source soft-drops a schemaless and a strict collection, then backs up
//! the tenant. A fresh server restores the backup. The dropped collections
//! stay dropped until UNDROP. After UNDROP every row reads back.

use super::backup_support::{drain_backup, push_restore};
use crate::harness::TestServer;

const TENANT: u64 = 1;

const SETUP: &[&str] = &[
    "CREATE COLLECTION ru_live (id STRING PRIMARY KEY, v INT) \
     WITH (engine='document_schemaless')",
    "INSERT INTO ru_live (id, v) VALUES ('l1', 1)",
    "CREATE COLLECTION ru_loose (id STRING PRIMARY KEY, v INT) \
     WITH (engine='document_schemaless')",
    "INSERT INTO ru_loose (id, v) VALUES ('a', 1)",
    "INSERT INTO ru_loose (id, v) VALUES ('b', 2)",
    "CREATE COLLECTION ru_strict (id STRING PRIMARY KEY, v INT) \
     WITH (engine='document_strict')",
    "INSERT INTO ru_strict (id, v) VALUES ('s1', 10)",
    "INSERT INTO ru_strict (id, v) VALUES ('s2', 20)",
    "DROP COLLECTION ru_loose",
    "DROP COLLECTION ru_strict",
];

async fn column(server: &TestServer, sql: &str) -> Vec<String> {
    let mut values: Vec<String> = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .filter_map(|row| row.into_iter().next())
        .collect();
    values.sort();
    values
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_soft_dropped_collection_comes_back_on_undrop() {
    let source = TestServer::start().await;
    for sql in SETUP {
        source
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let backup = drain_backup(&source.client, TENANT)
        .await
        .expect("take the backup");

    let target = TestServer::start().await;
    push_restore(&target.client, TENANT, backup)
        .await
        .unwrap_or_else(|e| panic!("restore: {e}"));
    assert_eq!(
        column(&target, "SELECT id FROM ru_live").await,
        vec!["l1"],
        "the live collection restores"
    );
    target
        .expect_error("SELECT id FROM ru_loose", "42P01")
        .await;
    target
        .expect_error("SELECT id FROM ru_strict", "42P01")
        .await;

    for name in ["ru_loose", "ru_strict"] {
        target
            .exec(&format!("UNDROP COLLECTION {name}"))
            .await
            .unwrap_or_else(|e| panic!("UNDROP COLLECTION {name}: {e}"));
    }
    assert_eq!(
        column(&target, "SELECT id FROM ru_loose").await,
        vec!["a", "b"],
        "the schemaless rows come back on UNDROP"
    );
    assert_eq!(
        column(&target, "SELECT v FROM ru_strict").await,
        vec!["10", "20"],
        "the strict rows come back on UNDROP"
    );
}
