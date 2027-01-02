// SPDX-License-Identifier: BUSL-1.1

//! A set operation over grouped joins keeps the value of the group key.

use crate::harness::TestServer;

#[tokio::test]
async fn a_union_of_grouped_joins_keeps_the_group_key() {
    let server = TestServer::start().await;
    for engine in ["", " WITH (engine='document_strict')"] {
        for sql in [
            format!("CREATE COLLECTION gj (id TEXT PRIMARY KEY, g TEXT, n INT){engine}"),
            "INSERT INTO gj (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2)".to_string(),
        ] {
            server
                .exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let grouped =
            "SELECT t.g, sum(t.n), count(*) FROM gj t JOIN gj r ON t.g = r.g GROUP BY t.g";
        let twice = vec![
            vec!["x", "1", "1"],
            vec!["x", "1", "1"],
            vec!["y", "2", "1"],
            vec!["y", "2", "1"],
        ];
        for sql in [
            format!(
                "WITH a AS ({grouped}), b AS ({grouped}) SELECT * FROM a UNION ALL SELECT * FROM b"
            ),
            format!("WITH a AS ({grouped}) SELECT * FROM a UNION ALL SELECT * FROM a"),
            format!("{grouped} UNION ALL {grouped}"),
        ] {
            let mut rows = server
                .query_rows(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            rows.sort();
            assert_eq!(rows, twice, "{sql}");
        }
        server.exec("DROP COLLECTION gj").await.expect("drop");
    }
}
