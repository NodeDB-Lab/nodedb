// SPDX-License-Identifier: BUSL-1.1

//! Regression test for #674: failed unique index build must roll back cleanly
//! and never appear in introspection surfaces.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_unique_index_build_rolls_back_and_retries() {
    let server = TestServer::start().await;

    server
        .exec("CREATE COLLECTION users (id TEXT PRIMARY KEY, email TEXT)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO users (id, email) VALUES ('1', 'a@b.com'), ('2', 'a@b.com')")
        .await
        .unwrap();

    server
        .expect_error(
            "CREATE UNIQUE INDEX users_email ON users (email)",
            "duplicate",
        )
        .await;

    // All introspection surfaces must show 0 / false.
    let show = server.query_rows("SHOW INDEXES ON users").await.unwrap();
    assert!(show.is_empty(), "SHOW INDEXES should be empty: {show:?}");

    let pg_con = server
        .query_rows("SELECT conname FROM pg_constraint WHERE conname = 'users_email'")
        .await
        .unwrap();
    assert!(pg_con.is_empty(), "pg_constraint should be empty");

    let info_con = server
        .query_rows(
            "SELECT constraint_name FROM information_schema.table_constraints \
             WHERE constraint_name = 'users_email'",
        )
        .await
        .unwrap();
    assert!(info_con.is_empty(), "information_schema should be empty");

    let pg_idx = server
        .query_rows(
            "SELECT indexrelid FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             WHERE c.relname = 'users_email'",
        )
        .await
        .unwrap();
    assert!(pg_idx.is_empty(), "pg_index should be empty");

    let relhasindex = &server
        .query_rows("SELECT relhasindex FROM pg_class WHERE relname = 'users'")
        .await
        .unwrap()[0][0];
    assert_eq!(relhasindex, "f", "relhasindex should be false");

    // Delete duplicate and retry.
    server
        .exec("DELETE FROM users WHERE id = '2'")
        .await
        .unwrap();
    server
        .exec("CREATE UNIQUE INDEX users_email ON users (email)")
        .await
        .unwrap();

    // Uniqueness is now enforced.
    server
        .expect_error(
            "INSERT INTO users (id, email) VALUES ('3', 'a@b.com')",
            "23505",
        )
        .await;
}
