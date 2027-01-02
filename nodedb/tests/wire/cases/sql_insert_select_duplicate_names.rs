// SPDX-License-Identifier: BUSL-1.1

//! `INSERT ... SELECT` without a target list, two items of one name.

use crate::harness::TestServer;

/// Without a target list an item writes the column it is named after. Two
/// items of one name would lose a value, so the statement is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_select_refuses_two_items_of_one_name() {
    let srv = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless"] {
        let table = |name: &str, columns: &str| {
            format!("CREATE COLLECTION {name}_{engine} ({columns}) WITH (engine='{engine}')")
        };
        for sql in [
            table("two_t", "id INT PRIMARY KEY, k TEXT"),
            table("two_u", "id INT PRIMARY KEY, k TEXT"),
            table("two_d", "id INT PRIMARY KEY, c1 TEXT, c2 TEXT"),
            format!("INSERT INTO two_t_{engine} (id, k) VALUES (1, 'a')"),
            format!("INSERT INTO two_u_{engine} (id, k) VALUES (1, 'p')"),
        ] {
            srv.exec(&sql).await.expect(&sql);
        }
        let source = format!(
            "SELECT x.id, x.k, y.k FROM two_t_{engine} x JOIN two_u_{engine} y ON x.id = y.id"
        );
        let refused = srv
            .exec(&format!("INSERT INTO two_d_{engine} {source}"))
            .await
            .expect_err("two items named k");
        assert!(refused.contains("42701"), "{engine}: {refused}");
        srv.exec(&format!("INSERT INTO two_d_{engine} (id, c1, c2) {source}"))
            .await
            .expect("named targets");
        assert_eq!(
            srv.query_rows(&format!("SELECT id, c1, c2 FROM two_d_{engine}"))
                .await
                .expect("read"),
            vec![vec!["1", "a", "p"]],
            "{engine}"
        );
    }
}
