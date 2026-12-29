// SPDX-License-Identifier: BUSL-1.1

//! Text written to a `UUID` or `BOOL` column is the value it spells, on every
//! engine. Text that spells none is refused with `22P02`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_is_typed_by_its_declared_column_on_every_engine() {
    let server = TestServer::start().await;
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("dt_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, u UUID, b BOOL) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, u, b) VALUES (1, '{}', 'yes'), (2, '{uuid}', TRUE)",
                uuid.to_uppercase()
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            server
                .query_rows(&format!(
                    "SELECT count(DISTINCT u), min(u) FROM {t} WHERE b = TRUE"
                ))
                .await
                .expect(engine),
            [["1", uuid]],
            "{engine}"
        );
        for refused in [
            format!("INSERT INTO {t} (id, u) VALUES (3, 'zzz')"),
            format!("INSERT INTO {t} (id, b) VALUES (3, 'maybe')"),
            format!("UPDATE {t} SET u = 'zzz' WHERE id = 1"),
            format!("UPDATE {t} SET b = 'maybe' WHERE id = 1"),
        ] {
            server.expect_error(&refused, "22P02").await;
        }
    }
}
