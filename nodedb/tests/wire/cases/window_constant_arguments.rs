// SPDX-License-Identifier: BUSL-1.1

//! The constant arguments of `NTILE`, `LAG` and `LEAD`: NULL, zero and a
//! negative offset.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_functions_read_null_and_negative_arguments() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "columnar"] {
        let t = format!("wca_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id TEXT PRIMARY KEY, n INT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, n) VALUES ('a', 1), ('b', 2), ('c', 3)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        // An empty string is NULL.
        for (call, expected) in [
            ("ntile(NULL)", ["", "", ""]),
            ("ntile(2)", ["1", "1", "2"]),
            ("lag(n, NULL)", ["", "", ""]),
            ("lag(n)", ["", "1", "2"]),
            ("lag(n, -1)", ["2", "3", ""]),
            ("lead(n, -1, 9)", ["9", "1", "2"]),
            ("lag(n, 0)", ["1", "2", "3"]),
        ] {
            let sql = format!("SELECT id, {call} OVER (ORDER BY id) AS w FROM {t} ORDER BY id");
            let rows = server.query_rows(&sql).await.expect(&sql);
            let got: Vec<&str> = rows.iter().map(|row| row[1].as_str()).collect();
            assert_eq!(got, expected, "{sql}");
        }
        server
            .expect_error(
                &format!("SELECT ntile(0) OVER (ORDER BY id) FROM {t}"),
                "must be greater than zero",
            )
            .await;
    }
}
