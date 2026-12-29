// SPDX-License-Identifier: BUSL-1.1

//! Each spelling of a string constant stores, compares and reads as the same
//! text. Client drivers write `E'..'` for a value that holds a backslash.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_string_spelling_stores_and_compares_as_its_text() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let table = format!("slf_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {table} (id INT PRIMARY KEY, s TEXT) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {table} (id, s) VALUES (1, E'a\\\\b'), (2, E'x\\ty'), \
                 (3, $$it's$$), (4, U&'\\0041'), (5, 'a\\b')"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (sql, expected) in [
            (
                format!("SELECT id, length(s) FROM {table} ORDER BY id"),
                vec![
                    vec!["1", "3"],
                    vec!["2", "3"],
                    vec!["3", "4"],
                    vec!["4", "1"],
                    vec!["5", "3"],
                ],
            ),
            (
                format!("SELECT id FROM {table} WHERE s = E'a\\\\b' ORDER BY id"),
                vec![vec!["1"], vec!["5"]],
            ),
            (
                format!("SELECT id FROM {table} WHERE s IN ($$it's$$, 'A') ORDER BY id"),
                vec![vec!["3"], vec!["4"]],
            ),
            (
                format!("SELECT s || E'\\x21' FROM {table} WHERE id = 4"),
                vec![vec!["A!"]],
            ),
        ] {
            assert_eq!(
                server.query_rows(&sql).await.expect(&sql),
                expected,
                "{engine}: {sql}"
            );
        }
        let update = format!("UPDATE {table} SET s = E'it\\'s' WHERE id = 4");
        server.exec(&update).await.expect(&update);
        assert_eq!(
            server
                .query_rows(&format!("SELECT s FROM {table} WHERE id = 4"))
                .await
                .expect("read"),
            vec![vec!["it's"]],
            "{engine}"
        );
    }
}
