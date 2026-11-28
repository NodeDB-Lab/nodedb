// SPDX-License-Identifier: BUSL-1.1

//! The primary key column of a strict collection keeps its name.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renaming_the_primary_key_column_is_refused() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION rename_pk (id INT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create");

    let error = server
        .exec("ALTER TABLE rename_pk RENAME COLUMN id TO uid")
        .await
        .expect_err("the primary key rename must be refused");
    assert!(error.contains("0A000"), "{error}");
    assert!(error.contains("primary key"), "{error}");

    server
        .exec("INSERT INTO rename_pk (id, name) VALUES (1, 'a')")
        .await
        .expect("the key keeps its name");
}
