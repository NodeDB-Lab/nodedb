// SPDX-License-Identifier: BUSL-1.1

//! `TRANSFER` moves a field between two rows of a key-value collection. On
//! any other engine it is refused by name and changes no row.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_on_a_document_collection_is_refused() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION te_doc").await.unwrap();
    srv.exec("INSERT INTO te_doc (id, gold) VALUES ('a', 1000), ('b', 100)")
        .await
        .unwrap();

    srv.expect_error(
        "SELECT TRANSFER('te_doc', 'a', 'b', 'gold', 500)",
        "TRANSFER needs a key-value collection",
    )
    .await;

    let rows = srv
        .query_rows("SELECT gold FROM te_doc WHERE id = 'a'")
        .await
        .unwrap();
    assert_eq!(rows[0][0], "1000");
}
