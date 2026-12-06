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

/// `TRANSFER_ITEM` moves a row between key-value collections. A document
/// collection on either side is refused by name and changes no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transfer_item_on_a_document_collection_is_refused() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION ti_doc").await.unwrap();
    srv.exec("CREATE COLLECTION ti_kv (id TEXT PRIMARY KEY, qty INT) WITH (engine='kv')")
        .await
        .unwrap();
    srv.exec("INSERT INTO ti_doc (id, qty) VALUES ('alice:sword', 1)")
        .await
        .unwrap();

    for sql in [
        "SELECT TRANSFER_ITEM('ti_doc', 'ti_kv', 'sword', 'alice', 'bob')",
        "SELECT TRANSFER_ITEM('ti_kv', 'ti_doc', 'sword', 'alice', 'bob')",
    ] {
        srv.expect_error(sql, "TRANSFER_ITEM needs a key-value collection")
            .await;
    }

    let rows = srv
        .query_rows("SELECT qty FROM ti_doc WHERE id = 'alice:sword'")
        .await
        .unwrap();
    assert_eq!(rows[0][0], "1");
}
