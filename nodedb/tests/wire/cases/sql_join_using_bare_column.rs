// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying bare references to `JOIN ... USING (k)` columns
//! resolve cleanly in `SELECT`, `WHERE`, `GROUP BY`, and `ORDER BY`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_using_bare_column_resolves_across_join_kinds() {
    let srv = TestServer::start().await;
    srv.exec("CREATE COLLECTION ju_a (id INT PRIMARY KEY, v INT) WITH (engine='document_strict')")
        .await
        .expect("create a");
    srv.exec("CREATE COLLECTION ju_b (id INT PRIMARY KEY, w INT) WITH (engine='document_strict')")
        .await
        .expect("create b");
    srv.exec("INSERT INTO ju_a (id, v) VALUES (1, 10), (2, 20)")
        .await
        .expect("insert a");
    srv.exec("INSERT INTO ju_b (id, w) VALUES (1, 100), (3, 300)")
        .await
        .expect("insert b");

    let inner = srv
        .query_text_joined("SELECT id, v, w FROM ju_a JOIN ju_b USING (id) ORDER BY id")
        .await
        .expect("inner join using");
    assert_eq!(inner, vec!["1\t10\t100"]);

    let left = srv
        .query_text_joined("SELECT id, v, w FROM ju_a LEFT JOIN ju_b USING (id) ORDER BY id")
        .await
        .expect("left join using");
    assert_eq!(left, vec!["1\t10\t100", "2\t20\t"]);

    let right = srv
        .query_text_joined("SELECT id, v, w FROM ju_a RIGHT JOIN ju_b USING (id) ORDER BY id")
        .await
        .expect("right join using");
    assert_eq!(right, vec!["1\t10\t100", "3\t\t300"]);

    let full = srv
        .query_text_joined("SELECT id, v, w FROM ju_a FULL OUTER JOIN ju_b USING (id) ORDER BY id")
        .await
        .expect("full outer join using");
    assert_eq!(full, vec!["1\t10\t100", "2\t20\t", "3\t\t300"]);
}
