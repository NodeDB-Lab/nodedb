// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests for `#783` (non-superuser `JOIN` inside a transaction)
//! and `#777` (extended-protocol `GRAPH ALGO SSSP` with bound start node).

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_superuser_join_inside_transaction_uses_table_grants() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION sw_ta (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create sw_ta");
    srv.exec(
        "CREATE COLLECTION sw_tb (id TEXT PRIMARY KEY, a_id TEXT, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create sw_tb");
    srv.exec("INSERT INTO sw_ta (id, owner) VALUES ('1', 'x')")
        .await
        .expect("insert sw_ta");
    srv.exec("INSERT INTO sw_tb (id, a_id, owner) VALUES ('1', '1', 'x')")
        .await
        .expect("insert sw_tb");
    srv.exec("CREATE ROLE sw_rt").await.expect("create role");
    srv.exec("GRANT SELECT ON sw_ta TO sw_rt")
        .await
        .expect("grant sw_ta");
    srv.exec("GRANT SELECT ON sw_tb TO sw_rt")
        .await
        .expect("grant sw_tb");
    srv.exec("CREATE USER sw_ut WITH PASSWORD 'pw_ut_123' ROLE sw_rt")
        .await
        .expect("create user");

    let (user_client, _user_conn) = srv
        .connect_as("sw_ut", "pw_ut_123")
        .await
        .expect("connect as sw_ut");
    let outside = user_client
        .query(
            "SELECT b.id FROM sw_tb b JOIN sw_ta a ON a.id = b.a_id WHERE b.owner = 'x'",
            &[],
        )
        .await
        .expect("join outside txn");
    assert_eq!(outside.len(), 1);
    assert_eq!(outside[0].get::<_, String>(0), "1");

    user_client.batch_execute("BEGIN").await.expect("begin");
    let single = user_client
        .query("SELECT id FROM sw_ta WHERE owner = 'x'", &[])
        .await
        .expect("single read inside txn");
    assert_eq!(single.len(), 1);
    let inside = user_client
        .query(
            "SELECT b.id FROM sw_tb b JOIN sw_ta a ON a.id = b.a_id WHERE b.owner = 'x'",
            &[],
        )
        .await
        .expect("join inside txn must succeed with table grants");
    assert_eq!(inside.len(), 1);
    assert_eq!(inside[0].get::<_, String>(0), "1");
    user_client.batch_execute("COMMIT").await.expect("commit");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graph_algo_sssp_with_bound_start_node_sends_row_description() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION sw_g (id TEXT PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .expect("create sw_g");
    srv.exec("INSERT INTO sw_g (id, name) VALUES ('x', 'X'), ('y', 'Y')")
        .await
        .expect("insert sw_g");
    srv.exec("GRAPH INSERT EDGE IN 'sw_g' FROM 'x' TO 'y' TYPE 'l'")
        .await
        .expect("insert edge");

    let rows = srv
        .client
        .query("GRAPH ALGO SSSP ON 'sw_g' FROM $1", &[&"x"])
        .await
        .expect("parameterized GRAPH ALGO SSSP must include RowDescription");
    assert_eq!(rows.len(), 2);
    let mut pairs: Vec<(String, String)> = rows
        .into_iter()
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![("x".into(), "0".into()), ("y".into(), "1".into())]
    );
}
