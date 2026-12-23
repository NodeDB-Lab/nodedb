// SPDX-License-Identifier: BUSL-1.1

//! #672: Session plan cache must invalidate on DROP + same-name recreate
//! (both `DROP` and `DROP ... PURGE`), schema/column changes, array recreate,
//! and database switches within the same session.

use crate::harness::TestServer;

#[tokio::test]
async fn select_star_replans_after_drop_purge_and_recreate_with_engine_switch() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION items (id INT PRIMARY KEY, name TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO items (id, name) VALUES (1, 'alpha')")
        .await
        .unwrap();
    let r1 = srv
        .query_rows("SELECT * FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1, vec![vec!["1", "alpha"]]);

    srv.exec("DROP COLLECTION items PURGE").await.unwrap();
    srv.exec(
        "CREATE COLLECTION items (id INT PRIMARY KEY, name TEXT, qty INT) WITH (engine='columnar')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO items (id, name, qty) VALUES (2, 'beta', 7)")
        .await
        .unwrap();
    let r2 = srv
        .query_rows("SELECT * FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r2, vec![vec!["2", "beta", "7"]]);
}

#[tokio::test]
async fn select_star_replans_after_soft_drop_and_recreate_with_changed_columns() {
    let srv = TestServer::start().await;

    srv.exec(
        "CREATE COLLECTION items (id INT PRIMARY KEY, a TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO items (id, a) VALUES (1, 'x')")
        .await
        .unwrap();
    let r1 = srv
        .query_rows("SELECT * FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r1, vec![vec!["1", "x"]]);

    srv.exec("DROP COLLECTION items").await.unwrap();
    srv.exec("CREATE COLLECTION items (id INT PRIMARY KEY, b INT) WITH (engine='document_strict')")
        .await
        .unwrap();
    srv.exec("INSERT INTO items (id, b) VALUES (2, 42)")
        .await
        .unwrap();
    let r2 = srv
        .query_rows("SELECT * FROM items ORDER BY id")
        .await
        .unwrap();
    assert_eq!(r2, vec![vec!["2", "42"]]);
}

#[tokio::test]
async fn select_star_isolated_across_databases() {
    let srv = TestServer::start().await;

    srv.exec("CREATE DATABASE db_a").await.unwrap();
    srv.exec("CREATE DATABASE db_b").await.unwrap();

    let (ca, ha) = srv
        .connect_as_database("nodedb", "nodedb", "db_a")
        .await
        .unwrap();
    ca.simple_query(
        "CREATE COLLECTION items (id INT PRIMARY KEY, v TEXT) WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    ca.simple_query("INSERT INTO items (id, v) VALUES (1, 'in_a')")
        .await
        .unwrap();
    let ra: Vec<Vec<String>> = ca
        .simple_query("SELECT * FROM items ORDER BY id")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(ra, vec![vec!["1", "in_a"]]);

    let (cb, hb) = srv
        .connect_as_database("nodedb", "nodedb", "db_b")
        .await
        .unwrap();
    cb.simple_query(
        "CREATE COLLECTION items (id INT PRIMARY KEY, v INT, extra TEXT) WITH (engine='columnar')",
    )
    .await
    .unwrap();
    cb.simple_query("INSERT INTO items (id, v, extra) VALUES (2, 99, 'in_b')")
        .await
        .unwrap();
    let rb: Vec<Vec<String>> = cb
        .simple_query("SELECT * FROM items ORDER BY id")
        .await
        .unwrap()
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(rb, vec![vec!["2", "99", "in_b"]]);
    ha.abort();
    hb.abort();
}
