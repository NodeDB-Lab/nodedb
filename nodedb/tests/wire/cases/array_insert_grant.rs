// SPDX-License-Identifier: BUSL-1.1

//! `INSERT INTO ARRAY <name>` asks for the grant on the array, not on the
//! keyword `ARRAY`. A grant on the array lets a user write it, and a user with
//! no grant is refused.

use crate::harness::TestServer;

const PASSWORD: &str = "array-grant-secret-71";

async fn insert_as(server: &TestServer, user: &str) -> Result<(), String> {
    run_as(
        server,
        user,
        "INSERT INTO ARRAY grant_grid COORDS (0, 0) VALUES (1.0)",
    )
    .await
}

async fn run_as(server: &TestServer, user: &str, sql: &str) -> Result<(), String> {
    let (client, handle) = server
        .connect_as(user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        e.as_db_error()
            .map(|db| db.code().code().to_string() + ": " + db.message())
            .unwrap_or_else(|| e.to_string())
    });
    drop(client);
    handle.abort();
    result
}

async fn seed(server: &TestServer) {
    for sql in [
        "CREATE ARRAY grant_grid DIMS (chrom INT64 [0..1], pos INT64 [0..4]) \
         ATTRS (qual FLOAT64) TILE_EXTENTS (1, 1)"
            .to_string(),
        format!("CREATE USER grid_writer PASSWORD '{PASSWORD}' ROLE readonly"),
        format!("CREATE USER grid_stranger PASSWORD '{PASSWORD}' ROLE readonly"),
        "GRANT INSERT ON grant_grid TO grid_writer".to_string(),
        "GRANT DELETE ON grant_grid TO grid_writer".to_string(),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_on_the_array_lets_a_user_insert_into_it() {
    let server = TestServer::start().await;
    seed(&server).await;

    insert_as(&server, "grid_writer")
        .await
        .expect("a user granted INSERT on the array writes it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_user_with_no_grant_cannot_insert_into_the_array() {
    let server = TestServer::start().await;
    seed(&server).await;

    let message = insert_as(&server, "grid_stranger")
        .await
        .expect_err("a user with no grant wrote the array");
    assert!(message.starts_with("42501"), "{message}");
    assert!(!message.contains("'array'"), "names the keyword: {message}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_follows_the_grant_on_the_array() {
    let server = TestServer::start().await;
    seed(&server).await;
    let sql = "DELETE FROM ARRAY grant_grid WHERE COORDS IN ((0, 0))";

    run_as(&server, "grid_writer", sql)
        .await
        .expect("a user granted DELETE on the array deletes from it");
    let message = run_as(&server, "grid_stranger", sql)
        .await
        .expect_err("a user with no grant deleted from the array");
    assert!(message.starts_with("42501"), "{message}");
}
