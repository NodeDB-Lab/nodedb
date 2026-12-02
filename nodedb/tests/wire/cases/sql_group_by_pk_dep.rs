// SPDX-License-Identifier: BUSL-1.1

//! End-to-end tests for GROUP BY primary-key functional dependency across
//! single-table queries, joins, grouping sets, composite primary keys,
//! correlated scalar subqueries, derived tables, and multi-version reads.

use crate::harness::TestServer;

async fn seed_users_and_orders(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION pkd_users (id TEXT PRIMARY KEY, name TEXT, email TEXT) \
         WITH (engine='document_strict', bitemporal=true)",
        "CREATE COLLECTION pkd_orders (id TEXT PRIMARY KEY, user_id TEXT, cat TEXT, amount INT) \
         WITH (engine='document_strict')",
        "INSERT INTO pkd_users (id, name, email) VALUES \
         ('u1', 'Alice', 'a@x'), ('u2', 'Bob', 'b@x'), ('u3', '', 'c@x')",
        "INSERT INTO pkd_orders (id, user_id, cat, amount) VALUES \
         ('o1', 'u1', 'books', 10), ('o2', 'u1', 'music', 20), \
         ('o3', 'u2', 'books', 30), ('o4', 'u3', 'books', 40)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn expected(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|cells| cells.iter().map(|c| (*c).to_string()).collect())
        .collect()
}

async fn sorted_rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

async fn assert_42803(server: &TestServer, sql: &str) {
    let Err(err) = server.client.simple_query(sql).await else {
        panic!("{sql}: expected SQLSTATE 42803 error");
    };
    let db = err
        .as_db_error()
        .unwrap_or_else(|| panic!("{sql}: no DB error on {err}"));
    assert_eq!(db.code().code(), "42803", "{sql}: {db:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_table_pk_dep_across_engines_and_hidden_clauses() {
    let server = TestServer::start().await;
    seed_users_and_orders(&server).await;

    let sql = "SELECT id, name, COUNT(*) AS n FROM pkd_users \
               GROUP BY id HAVING email <> 'c@x' ORDER BY name DESC";
    assert_eq!(
        server.query_column_names(sql).await.expect(sql),
        vec!["id", "name", "n"]
    );
    assert_eq!(
        server.query_rows(sql).await.expect(sql),
        expected(&[&["u2", "Bob", "1"], &["u1", "Alice", "1"]])
    );

    let computed = "SELECT id, UPPER(name) AS uname, COUNT(*) AS n FROM pkd_users \
                    GROUP BY id ORDER BY id";
    assert_eq!(
        server.query_column_names(computed).await.expect(computed),
        vec!["id", "uname", "n"]
    );
    assert_eq!(
        server.query_rows(computed).await.expect(computed),
        expected(&[&["u1", "ALICE", "1"], &["u2", "BOB", "1"], &["u3", "", "1"],])
    );

    // Columnar with declared non-`id` primary key (`sku`).
    for stmt in [
        "CREATE COLLECTION pkd_items (sku TEXT PRIMARY KEY, label TEXT, price INT) \
         WITH (engine='columnar')",
        "INSERT INTO pkd_items (sku, label, price) VALUES \
         ('s1', 'Beta', 10), ('s2', 'Alpha', 20), ('s3', 'Gamma', 3)",
    ] {
        server.exec(stmt).await.expect(stmt);
    }
    let col_sql = "SELECT sku, label, COUNT(*) AS n FROM pkd_items \
                   GROUP BY sku HAVING price > 5 ORDER BY label";
    assert_eq!(
        server.query_column_names(col_sql).await.expect(col_sql),
        vec!["sku", "label", "n"]
    );
    assert_eq!(
        server.query_rows(col_sql).await.expect(col_sql),
        expected(&[&["s2", "Alpha", "1"], &["s1", "Beta", "1"]])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_pk_dep_supports_clauses_stars_and_valid_grouping_sets() {
    let server = TestServer::start().await;
    seed_users_and_orders(&server).await;

    let sql = "SELECT u.id, u.name, UPPER(u.name) AS uname, COUNT(o.id) AS cnt \
               FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id \
               GROUP BY u.id HAVING u.name <> '' ORDER BY u.name DESC";
    assert_eq!(
        server.query_column_names(sql).await.expect(sql),
        vec!["id", "name", "uname", "cnt"]
    );
    assert_eq!(
        server.query_rows(sql).await.expect(sql),
        expected(&[&["u2", "Bob", "BOB", "1"], &["u1", "Alice", "ALICE", "2"],])
    );

    // Columns referenced only in HAVING / ORDER BY stay hidden from SELECT output.
    let hidden = "SELECT u.id, COUNT(o.id) AS cnt \
                  FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id \
                  GROUP BY u.id HAVING u.name <> '' ORDER BY u.email DESC";
    assert_eq!(
        server.query_column_names(hidden).await.expect(hidden),
        vec!["id", "cnt"]
    );
    assert_eq!(
        server.query_rows(hidden).await.expect(hidden),
        expected(&[&["u2", "1"], &["u1", "2"]])
    );

    // Qualified wildcard expands only `u`'s non-reserved declared columns.
    let star = "SELECT u.*, COUNT(o.id) AS cnt \
                FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id \
                GROUP BY u.id ORDER BY u.id";
    assert_eq!(
        server.query_column_names(star).await.expect(star),
        vec!["id", "name", "email", "cnt"]
    );
    assert_eq!(
        server.query_rows(star).await.expect(star),
        expected(&[
            &["u1", "Alice", "a@x", "2"],
            &["u2", "Bob", "b@x", "1"],
            &["u3", "", "c@x", "1"],
        ])
    );

    // `u.id` sits outside ROLLUP so it is active in every grouping set.
    let rollup = "SELECT u.id, u.name, o.cat, SUM(o.amount) AS total \
                  FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id \
                  GROUP BY u.id, ROLLUP(o.cat)";
    assert_eq!(
        sorted_rows(&server, rollup).await,
        expected(&[
            &["u1", "Alice", "", "30"],
            &["u1", "Alice", "books", "10"],
            &["u1", "Alice", "music", "20"],
            &["u2", "Bob", "", "30"],
            &["u2", "Bob", "books", "30"],
            &["u3", "", "", "40"],
            &["u3", "", "books", "40"],
        ])
    );

    // Columns of the non-PK-grouped relation and invalid grouping sets fail with 42803.
    for bad in [
        "SELECT u.id, o.id, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, o.amount, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, UPPER(o.id), COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id HAVING o.amount > 0",
        "SELECT u.id, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id ORDER BY o.amount",
        "SELECT u.id, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY u.id ORDER BY o.id",
        "SELECT u.id, u.name, COUNT(*) FROM pkd_users u GROUP BY ROLLUP(u.id)",
        "SELECT u.id, u.name, COUNT(*) FROM pkd_users u JOIN pkd_orders o ON u.id = o.user_id GROUP BY ROLLUP(u.id, o.cat)",
    ] {
        assert_42803(&server, bad).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composite_pk_derived_table_and_all_versions_guards() {
    let server = TestServer::start().await;
    seed_users_and_orders(&server).await;

    for stmt in [
        "CREATE COLLECTION pkd_metrics (region TEXT PRIMARY KEY, id INT PRIMARY KEY, label TEXT, val INT) \
         WITH (engine='columnar')",
        "INSERT INTO pkd_metrics (region, id, label, val) VALUES \
         ('eu', 1, 'alpha', 10), ('eu', 2, 'beta', 20)",
    ] {
        server.exec(stmt).await.expect(stmt);
    }

    let full_pk = "SELECT region, id, label, SUM(val) AS s FROM pkd_metrics \
                   GROUP BY region, id ORDER BY label DESC";
    assert_eq!(
        server.query_rows(full_pk).await.expect(full_pk),
        expected(&[&["eu", "2", "beta", "20"], &["eu", "1", "alpha", "10"]])
    );

    // Partial composite PK, derived table, and multi-version audit scan must fail with 42803.
    server
        .exec("UPDATE pkd_users SET name = 'Alicia' WHERE id = 'u1'")
        .await
        .expect("update bitemporal row");
    for bad in [
        "SELECT region, label, SUM(val) FROM pkd_metrics GROUP BY region",
        "SELECT region, SUM(val) FROM pkd_metrics GROUP BY region ORDER BY label",
        "SELECT d.id, d.name, COUNT(*) FROM (SELECT id, name FROM pkd_users) AS d GROUP BY d.id",
        "SELECT id, name, COUNT(*) FROM pkd_users AS OF SYSTEM TIME NULL GROUP BY id",
    ] {
        assert_42803(&server, bad).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn correlated_scalar_subquery_reads_pk_dep_column() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION pkd_sc_users (id TEXT PRIMARY KEY, fav_cat TEXT, email TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION pkd_sc_orders (id TEXT PRIMARY KEY, user_id TEXT, cat TEXT, amount INT) \
         WITH (engine='document_strict')",
        "INSERT INTO pkd_sc_users (id, fav_cat, email) VALUES \
         ('u1', 'books', 'a@x'), ('u2', 'music', 'b@x'), ('u3', 'none', 'c@x')",
        "INSERT INTO pkd_sc_orders (id, user_id, cat, amount) VALUES \
         ('o1', 'u1', 'books', 10), ('o2', 'u1', 'music', 20), \
         ('o3', 'u2', 'books', 30)",
    ] {
        server.exec(sql).await.expect(sql);
    }

    let single = "SELECT u.id, (SELECT SUM(o.amount) FROM pkd_sc_orders o WHERE o.cat = u.fav_cat) AS m \
                  FROM pkd_sc_users u GROUP BY u.id ORDER BY u.id";
    assert_eq!(
        server.query_column_names(single).await.expect(single),
        vec!["id", "m"]
    );
    assert_eq!(
        server.query_rows(single).await.expect(single),
        expected(&[&["u1", "40"], &["u2", "20"], &["u3", ""]])
    );

    let joined = "SELECT u.id, (SELECT MAX(x.amount) FROM pkd_sc_orders x WHERE x.cat = u.fav_cat) AS m \
                  FROM pkd_sc_users u JOIN pkd_sc_orders o ON u.id = o.user_id \
                  GROUP BY u.id ORDER BY u.id";
    assert_eq!(
        server.query_rows(joined).await.expect(joined),
        expected(&[&["u1", "30"], &["u2", "20"]])
    );

    assert_42803(
        &server,
        "SELECT u.id, (SELECT MAX(x.amount) FROM pkd_sc_orders x WHERE x.cat = o.cat) AS m \
         FROM pkd_sc_users u JOIN pkd_sc_orders o ON u.id = o.user_id GROUP BY u.id",
    )
    .await;
}
