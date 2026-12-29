// SPDX-License-Identifier: BUSL-1.1

//! A KV row keeps its place in every index of its collection when one of its
//! columns holds a value that needs the typed row form, such as a UUID.

use crate::harness::TestServer;

const UUID: &str = "123e4567-e89b-12d3-a456-426614174000";

async fn ids(server: &TestServer, sql: &str) -> Vec<String> {
    let mut found: Vec<String> = server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    found.sort();
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_typed_row_stays_in_each_index() {
    let server = TestServer::start().await;
    for (name, index_first) in [("kitr_live", true), ("kitr_backfill", false)] {
        let indexes = [
            format!("CREATE INDEX {name}_v ON {name} (v)"),
            format!("CREATE INDEX {name}_w ON {name} (w)"),
            format!("CREATE INDEX {name}_d ON {name} (d)"),
            format!("CREATE SORTED INDEX {name}_s ON {name} (n DESC) KEY id"),
        ];
        let rows = [
            format!("INSERT INTO {name} (id, w, n, v) VALUES ('1', 'a', 10, '{UUID}')"),
            format!("INSERT INTO {name} (id, w, n, d) VALUES ('2', 'a', 20, INTERVAL '1 hour')"),
            format!("INSERT INTO {name} (id, w, n) VALUES ('3', 'a', 30)"),
        ];
        let create = format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, v UUID, w TEXT, n INT, d DURATION) \
             WITH (engine='kv')"
        );
        let (first, second): (&[String], &[String]) = if index_first {
            (&indexes, &rows)
        } else {
            (&rows, &indexes)
        };
        for sql in std::iter::once(&create).chain(first).chain(second) {
            server.exec(sql).await.expect(sql);
        }
        for (question, expected) in [
            ("w = 'a'".to_string(), vec!["1", "2", "3"]),
            (format!("v = '{UUID}'"), vec!["1"]),
            (format!("v = '{}'", UUID.to_uppercase()), vec!["1"]),
            ("d = INTERVAL '1 hour'".to_string(), vec!["2"]),
        ] {
            let sql = format!("SELECT id FROM {name} WHERE {question}");
            assert_eq!(ids(&server, &sql).await, expected, "{sql}");
        }
        let top = server
            .query_rows(&format!("SELECT * FROM TOPK({name}_s, 5)"))
            .await
            .expect("topk");
        let keys: Vec<&str> = top.iter().map(|row| row[1].as_str()).collect();
        assert_eq!(keys, ["3", "2", "1"], "{top:?}");

        // A later write of the typed row moves its entries.
        let update = format!("UPDATE {name} SET w = 'b', n = 40 WHERE id = '1'");
        server.exec(&update).await.expect(&update);
        for (question, expected) in [("w = 'a'", vec!["2", "3"]), ("w = 'b'", vec!["1"])] {
            let sql = format!("SELECT id FROM {name} WHERE {question}");
            assert_eq!(ids(&server, &sql).await, expected, "{sql}");
        }
    }
}
