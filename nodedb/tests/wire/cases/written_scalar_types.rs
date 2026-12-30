// SPDX-License-Identifier: BUSL-1.1

//! A written value takes the type of its declared column on every engine, as
//! a literal and as a computed value.

use crate::harness::TestServer;

const ENGINES: [&str; 4] = ["document_strict", "document_schemaless", "columnar", "kv"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_number_written_to_a_text_column_is_text() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("nt_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, v TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, v, n) VALUES (1, 1, 1), (2, '1', 1), (3, TRUE, 1), (4, 'z', 0)"
            ),
            format!("UPDATE {t} SET v = n + 1 WHERE id = 4"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            server
                .query_rows(&format!(
                    "SELECT v, count(*) FROM {t} GROUP BY v ORDER BY 2 DESC, 1"
                ))
                .await
                .expect(engine),
            [["1", "3"], ["true", "1"]],
            "{engine}"
        );
        assert_eq!(
            server
                .query_text(&format!("SELECT id FROM {t} WHERE v LIKE '1%' ORDER BY id"))
                .await
                .expect(engine),
            ["1", "2", "4"],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_of_another_kind_is_refused() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("ok_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, b BOOL, u UUID, d DURATION) \
                 WITH (engine='{engine}')"
            ))
            .await
            .expect(engine);
        for (column, value) in [
            ("b", "1.5"),
            ("b", "TIMESTAMP '2024-01-02 03:04:05'"),
            ("u", "5"),
            ("u", "TRUE"),
            ("d", "1.5"),
            ("d", "TRUE"),
        ] {
            server
                .expect_error(
                    &format!("INSERT INTO {t} (id, {column}) VALUES (1, {value})"),
                    "42804",
                )
                .await;
        }
        server
            .exec(&format!("INSERT INTO {t} (id, b) VALUES (1, 1), (2, 0)"))
            .await
            .expect(engine);
        assert_eq!(
            server
                .query_text(&format!("SELECT id FROM {t} WHERE b = TRUE"))
                .await
                .expect(engine),
            ["1"],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn json_text_is_one_whole_value() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("jw_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, v JSONB) WITH (engine='{engine}')"
            ))
            .await
            .expect(engine);
        for text in ["2024-01-02", "{\"a\":1} x", "[1] [2]", "maybe", ""] {
            server
                .expect_error(
                    &format!("INSERT INTO {t} (id, v) VALUES (1, '{text}')"),
                    "22P02",
                )
                .await;
        }
        for sql in [format!(
            "INSERT INTO {t} (id, v) VALUES (1, '5'), (2, '{{\"a\":7}} '), (3, 'true')"
        )] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            server
                .query_text(&format!(
                    "SELECT coalesce(v->>'a', 'none') FROM {t} ORDER BY id"
                ))
                .await
                .expect(engine),
            ["none", "7", "none"],
            "{engine}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_number_inside_a_json_document_stays_a_number() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let t = format!("jn_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, v JSONB) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, v) VALUES (1, '{{\"a\":1.5,\"b\":[2.25]}}'), (2, '1.5')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        assert_eq!(
            server
                .query_text(&format!("SELECT v FROM {t} ORDER BY id"))
                .await
                .expect(engine),
            ["{\"a\":1.5,\"b\":[2.25]}", "1.5"],
            "{engine}"
        );
        assert_eq!(
            server
                .query_text(&format!("SELECT id FROM {t} WHERE v @> '{{\"a\":1.5}}'"))
                .await
                .expect(engine),
            ["1"],
            "{engine}"
        );
    }
}
