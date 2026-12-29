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

    // WHERE on bare USING column for RIGHT and FULL OUTER joins.
    let right_where = srv
        .query_text_joined(
            "SELECT id, v, w FROM ju_a RIGHT JOIN ju_b USING (id) WHERE id = 3 ORDER BY id",
        )
        .await
        .expect("right join using where");
    assert_eq!(right_where, vec!["3\t\t300"]);

    let full_where_right = srv
        .query_text_joined(
            "SELECT id, v, w FROM ju_a FULL OUTER JOIN ju_b USING (id) WHERE id = 3 ORDER BY id",
        )
        .await
        .expect("full outer join using where right-only row");
    assert_eq!(full_where_right, vec!["3\t\t300"]);

    let full_where_left = srv
        .query_text_joined(
            "SELECT id, v, w FROM ju_a FULL OUTER JOIN ju_b USING (id) WHERE id = 2 ORDER BY id",
        )
        .await
        .expect("full outer join using where left-only row");
    assert_eq!(full_where_left, vec!["2\t20\t"]);

    // GROUP BY + HAVING + ORDER BY on bare USING column for RIGHT and FULL OUTER joins.
    let right_group = srv
        .query_text_joined(
            "SELECT id, count(*) FROM ju_a RIGHT JOIN ju_b USING (id) GROUP BY id ORDER BY id",
        )
        .await
        .expect("right join using group by");
    assert_eq!(right_group, vec!["1\t1", "3\t1"]);

    let full_group = srv
        .query_text_joined(
            "SELECT id, count(*) FROM ju_a FULL OUTER JOIN ju_b USING (id) GROUP BY id ORDER BY id",
        )
        .await
        .expect("full outer join using group by");
    assert_eq!(full_group, vec!["1\t1", "2\t1", "3\t1"]);

    let full_having = srv
        .query_text_joined(
            "SELECT id, count(*) FROM ju_a FULL OUTER JOIN ju_b USING (id) \
             GROUP BY id HAVING id >= 2 ORDER BY id",
        )
        .await
        .expect("full outer join using group by having");
    assert_eq!(full_having, vec!["2\t1", "3\t1"]);
}
