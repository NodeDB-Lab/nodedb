// SPDX-License-Identifier: BUSL-1.1

//! Regression test for `#756`: `SELECT ... FOR UPDATE`, `FOR SHARE`,
//! `NOWAIT`, and `SKIP LOCKED` must be refused with SQLSTATE `0A000` instead of
//! running silently as unlocked reads.

use crate::harness::TestServer;

#[tokio::test]
async fn select_locking_clauses_are_refused_with_0a000() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION lk_refuse (id TEXT PRIMARY KEY, status TEXT NOT NULL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create collection");
    server
        .exec("INSERT INTO lk_refuse (id, status) VALUES ('c', 'q')")
        .await
        .expect("seed row");

    for sql in [
        "SELECT id FROM lk_refuse WHERE id = 'c' FOR UPDATE",
        "SELECT id FROM lk_refuse WHERE id = 'c' FOR SHARE",
        "SELECT id FROM lk_refuse WHERE id = 'c' FOR UPDATE NOWAIT",
        "SELECT id FROM lk_refuse WHERE id = 'c' FOR UPDATE SKIP LOCKED",
    ] {
        server.expect_error(sql, "0A000").await;
    }
}
