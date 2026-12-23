// SPDX-License-Identifier: BUSL-1.1

//! `DROP COLLECTION` deletes only sequences owned by that collection's
//! `SERIAL` / `BIGSERIAL` columns, leaving other collections' sequences and
//! standalone user sequences sharing `{coll}_*_seq` naming intact.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_collection_preserves_other_collection_and_user_sequences() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION orders (id TEXT PRIMARY KEY) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION orders_archive (id SERIAL PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SEQUENCE orders_invoice_seq")
        .await
        .unwrap();
    server
        .exec("INSERT INTO orders_archive (name) VALUES ('a'), ('b')")
        .await
        .unwrap();

    let first = server
        .query_text("SELECT nextval('orders_invoice_seq')")
        .await
        .unwrap();
    assert_eq!(first, vec!["1".to_string()]);

    server.exec("DROP COLLECTION orders").await.unwrap();

    let seqs = server.query_text("SHOW SEQUENCES").await.unwrap();
    assert!(
        seqs.iter().any(|s| s == "orders_archive_id_seq"),
        "other collection SERIAL sequence must survive: {seqs:?}"
    );
    assert!(
        seqs.iter().any(|s| s == "orders_invoice_seq"),
        "standalone user sequence must survive: {seqs:?}"
    );

    let next = server
        .query_text("SELECT nextval('orders_invoice_seq')")
        .await
        .unwrap();
    assert_eq!(next, vec!["2".to_string()]);

    server
        .exec("INSERT INTO orders_archive (name) VALUES ('c')")
        .await
        .unwrap();
    let rows = server
        .query_text_joined("SELECT id, name FROM orders_archive ORDER BY name")
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2], "3\tc");

    // Dropping the collection that actually owns its SERIAL sequence still removes it.
    server.exec("DROP COLLECTION orders_archive").await.unwrap();
    let after = server.query_text("SHOW SEQUENCES").await.unwrap();
    assert!(!after.iter().any(|s| s == "orders_archive_id_seq"));
    assert!(after.iter().any(|s| s == "orders_invoice_seq"));
}

/// The sequence of a column `ALTER ... ADD COLUMN` added belongs to the
/// collection too, and a block that drops the collection drops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_serial_column_takes_its_sequence_with_the_collection() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION tickets (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
        "ALTER COLLECTION tickets ADD COLUMN n SERIAL",
        "CREATE SEQUENCE tickets_extra_seq",
        "BEGIN",
        "DROP COLLECTION tickets",
        "COMMIT",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let left = server.query_text("SHOW SEQUENCES").await.unwrap();
    assert!(!left.iter().any(|s| s == "tickets_n_seq"), "{left:?}");
    assert!(left.iter().any(|s| s == "tickets_extra_seq"), "{left:?}");
}

/// A SERIAL column does not take over a sequence a user made.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_column_refuses_a_taken_sequence_name() {
    let server = TestServer::start().await;
    server
        .exec("CREATE SEQUENCE bills_id_seq START 500")
        .await
        .unwrap();
    server
        .expect_error(
            "CREATE COLLECTION bills (id SERIAL PRIMARY KEY) WITH (engine='document_strict')",
            "42P07",
        )
        .await;
    let next = server
        .query_text("SELECT nextval('bills_id_seq')")
        .await
        .unwrap();
    assert_eq!(next, vec!["500".to_string()]);
}
