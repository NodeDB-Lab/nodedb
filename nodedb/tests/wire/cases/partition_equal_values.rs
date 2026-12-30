// SPDX-License-Identifier: BUSL-1.1

//! `PARTITION BY` puts equal values in one partition, as `GROUP BY` puts
//! them in one group, and a `BYTEA` cast to text prints its hex form.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_values_share_one_window_partition() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("pe_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, d DECIMAL, j JSONB) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, d, j) VALUES (1, 2.000, '{{\"a\":1,\"b\":2,\"c\":3}}'), \
                 (2, 2, '{{\"a\":1,\"b\":2,\"c\":3}}'), (3, 2.5, '{{\"a\":1}}')"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for column in ["d", "j"] {
            assert_eq!(
                server
                    .query_text(&format!(
                        "SELECT count(*) OVER (PARTITION BY {column}) FROM {t} ORDER BY id"
                    ))
                    .await
                    .expect(engine),
                ["2", "2", "1"],
                "{engine} {column}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_cast_to_text_are_hex() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("bt_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, v BYTEA) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, v) VALUES (1, '\\x01ff'), (2, '\\x')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            server
                .query_text(&format!("SELECT v::text || '!' FROM {t} ORDER BY id"))
                .await
                .expect(engine),
            ["\\x01ff!", "\\x!"],
            "{engine}"
        );
    }
}
