// SPDX-License-Identifier: BUSL-1.1

//! A row written before several `DROP COLUMN` statements keeps each value
//! under its own column.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn old_rows_read_their_own_columns_after_two_drops() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION drop_order (id INT PRIMARY KEY, a TEXT, b TEXT, c TEXT, d TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO drop_order (id, a, b, c, d) VALUES (1, 'A', 'B', 'C', 'D')",
        "ALTER TABLE drop_order DROP COLUMN a",
        "ALTER TABLE drop_order DROP COLUMN c",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let rows = server
        .query_rows("SELECT b, d FROM drop_order")
        .await
        .expect("read after two drops");
    assert_eq!(rows, [["B", "D"]]);

    // A rewrite decodes the old row, so it must keep the same values.
    server
        .exec("UPDATE drop_order SET d = 'D2' WHERE id = 1")
        .await
        .expect("update an old row");
    let rows = server
        .query_rows("SELECT b, d FROM drop_order")
        .await
        .expect("read the rewritten row");
    assert_eq!(rows, [["B", "D2"]]);
}
