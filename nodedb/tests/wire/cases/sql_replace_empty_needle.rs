// SPDX-License-Identifier: BUSL-1.1

//! `replace(s, '', repl)` leaves `s` unchanged, matching PostgreSQL.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replace_empty_needle_returns_input_unchanged() {
    let server = TestServer::start().await;
    assert_eq!(
        server
            .query_text("SELECT replace('aaa', '', 'b')")
            .await
            .expect("constant replace empty needle"),
        vec!["aaa"]
    );
    assert_eq!(
        server
            .query_text("SELECT replace('', '', 'b')")
            .await
            .expect("constant replace empty input"),
        vec![""]
    );
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("rep_empty_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, s TEXT, needle TEXT) WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (id, s, needle) VALUES (1, 'aaa', ''), (2, 'aba', 'a')"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let q = format!("SELECT replace(s, needle, 'x') FROM {t} ORDER BY id");
        assert_eq!(
            server.query_text(&q).await.expect(&q),
            vec!["aaa", "xbx"],
            "{q}"
        );
    }
}
