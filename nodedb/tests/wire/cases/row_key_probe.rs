// SPDX-License-Identifier: BUSL-1.1

//! `nodedb.row_key_probe` takes three modes, and each mode gives the rows of a
//! right plan.

use crate::harness::TestServer;

#[tokio::test]
async fn the_probe_turns_on_and_off_in_a_session() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION probe_t (id TEXT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
        "CREATE COLLECTION probe_r (id TEXT PRIMARY KEY, g TEXT) WITH (engine='document_strict')",
        "INSERT INTO probe_t (id, g) VALUES ('a', 'x')",
        "INSERT INTO probe_r (id, g) VALUES ('1', 'x')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for mode in ["off", "log", "refuse"] {
        server
            .exec(&format!("SET nodedb.row_key_probe = '{mode}'"))
            .await
            .expect(mode);
        let rows = server
            .query_rows(
                "SELECT * FROM (SELECT t.id, r.id AS rid FROM probe_t t \
                 JOIN probe_r r ON r.g = t.g ORDER BY 1 LIMIT 1) q",
            )
            .await
            .expect(mode);
        assert_eq!(rows, vec![vec!["a", "1"]], "{mode}");
    }
    let refused = server
        .exec("SET nodedb.row_key_probe = 'loud'")
        .await
        .expect_err("an unknown mode");
    assert!(refused.contains("22023"), "{refused}");
}
