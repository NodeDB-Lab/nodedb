// SPDX-License-Identifier: BUSL-1.1

//! A CRDT collection refuses a `GENERATED ALWAYS AS (expr)` field with
//! SQLSTATE `0A000`.
//!
//! Every replica merges a CRDT collection's state on its own, so a
//! server-computed field diverges from the replica that produced the delta.

use crate::harness::TestServer;

const MESSAGE: &str = "GENERATED ALWAYS AS is not supported on a CRDT collection";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_crdt_with_generated_field_is_refused() {
    let server = TestServer::start().await;

    server
        .expect_error(
            "CREATE COLLECTION crdt_gen (\
                 id TEXT PRIMARY KEY, price FLOAT, \
                 tax FLOAT GENERATED ALWAYS AS (price * 0.1)) \
             WITH (crdt=true)",
            "0A000",
        )
        .await;
    server
        .expect_error(
            "CREATE COLLECTION crdt_gen (\
                 id TEXT PRIMARY KEY, price FLOAT, \
                 tax FLOAT GENERATED ALWAYS AS (price * 0.1)) \
             WITH (crdt=true)",
            MESSAGE,
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_non_crdt_with_generated_field_is_accepted() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION plain_gen (\
                 id TEXT PRIMARY KEY, price FLOAT, \
                 tax FLOAT GENERATED ALWAYS AS (price * 0.1))",
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alter_add_generated_field_on_crdt_is_refused() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION crdt_alter (id TEXT PRIMARY KEY, price FLOAT) WITH (crdt=true)")
        .await
        .unwrap();

    server
        .expect_error(
            "ALTER COLLECTION crdt_alter ADD COLUMN tax FLOAT GENERATED ALWAYS AS (price * 0.1)",
            "0A000",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alter_add_plain_field_on_crdt_is_accepted() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION crdt_plain (id TEXT PRIMARY KEY, price FLOAT) WITH (crdt=true)")
        .await
        .unwrap();

    server
        .exec("ALTER COLLECTION crdt_plain ADD COLUMN note TEXT")
        .await
        .unwrap();
}
