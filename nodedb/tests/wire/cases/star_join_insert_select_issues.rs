// SPDX-License-Identifier: BUSL-1.1

//! Regression tests for:
//! - `#711`: `SELECT t.*` on a self-join where only one side has an alias.
//! - `#715`: `SELECT *` over a join with a derived table or CTE.
//! - `#712`: `INSERT INTO ... SELECT t.*` over a join (schemaless and strict targets).

use crate::harness::TestServer;

fn col_names(msgs: &[tokio_postgres::SimpleQueryMessage]) -> Vec<String> {
    msgs.iter()
        .find_map(|m| {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = m {
                Some(row.columns().iter().map(|c| c.name().to_string()).collect())
            } else {
                None
            }
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn self_join_one_alias_star_hides_base_name() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION nodes_711 (id TEXT PRIMARY KEY, parent_id TEXT, title TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO nodes_711 (id, parent_id, title) VALUES \
             ('a', NULL, 'root'), ('b', 'a', 'child'), ('c', 'b', 'leaf')",
        )
        .await
        .unwrap();

    let msgs = server
        .client
        .simple_query(
            "SELECT nodes_711.* FROM nodes_711 \
             JOIN nodes_711 p ON p.id = nodes_711.parent_id ORDER BY nodes_711.id",
        )
        .await
        .unwrap();
    assert_eq!(col_names(&msgs), vec!["id", "parent_id", "title"]);
    let rows: Vec<Vec<String>> = msgs
        .iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(
                (0..r.len())
                    .map(|i| r.get(i).unwrap_or("").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    assert_eq!(rows, vec![vec!["b", "a", "child"], vec!["c", "b", "leaf"],]);

    let p_rows = server
        .query_rows(
            "SELECT p.* FROM nodes_711 \
             JOIN nodes_711 p ON p.id = nodes_711.parent_id ORDER BY nodes_711.id",
        )
        .await
        .unwrap();
    assert_eq!(
        p_rows,
        vec![vec!["a", "", "root"], vec!["b", "a", "child"],]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn join_with_derived_table_and_cte_emits_bare_column_names() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION orders_715 (id TEXT PRIMARY KEY, customer_id TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION customers_715 (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO orders_715 (id, customer_id) VALUES ('o1', 'c1')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO customers_715 (id, name) VALUES ('c1', 'Ann')")
        .await
        .unwrap();

    let derived = server
        .client
        .simple_query(
            "SELECT * FROM orders_715 o \
             JOIN (SELECT * FROM customers_715) c ON c.id = o.customer_id",
        )
        .await
        .unwrap();
    assert_eq!(col_names(&derived), vec!["id", "customer_id", "id", "name"]);

    let outer = server
        .query_rows(
            "SELECT name, customer_id FROM \
             (SELECT * FROM orders_715 o \
              JOIN (SELECT * FROM customers_715) c ON c.id = o.customer_id) q",
        )
        .await
        .unwrap();
    assert_eq!(outer, vec![vec!["Ann", "c1"]]);

    let cte = server
        .query_rows(
            "WITH q AS (SELECT * FROM orders_715 o \
                        JOIN (SELECT * FROM customers_715) c ON c.id = o.customer_id) \
             SELECT name FROM q",
        )
        .await
        .unwrap();
    assert_eq!(cte, vec![vec!["Ann"]]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn insert_select_qualified_star_over_join_projects_selected_columns() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION orders_712 (id TEXT PRIMARY KEY, customer_id TEXT, total INT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "CREATE COLLECTION customers_712 (id TEXT PRIMARY KEY, name TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO orders_712 (id, customer_id, total) \
             VALUES ('o1', 'c1', 10), ('o2', 'c2', 20)",
        )
        .await
        .unwrap();
    server
        .exec("INSERT INTO customers_712 (id, name) VALUES ('c1', 'Ann'), ('c2', 'Ben')")
        .await
        .unwrap();

    // Schemaless target stores bare fields without `o.`/`c.` prefixes.
    server.exec("CREATE COLLECTION copies_712").await.unwrap();
    server
        .exec(
            "INSERT INTO copies_712 SELECT o.* FROM orders_712 o \
             JOIN customers_712 c ON c.id = o.customer_id",
        )
        .await
        .unwrap();
    let count = server
        .query_rows("SELECT count(*) FROM copies_712 WHERE id = 'o1'")
        .await
        .unwrap();
    assert_eq!(count, vec![vec!["1"]]);

    // Strict target accepts the projected columns without NULL PK error.
    server
        .exec(
            "CREATE COLLECTION archive_712 (id TEXT PRIMARY KEY, customer_id TEXT, total INT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec(
            "INSERT INTO archive_712 SELECT o.* FROM orders_712 o \
             JOIN customers_712 c ON c.id = o.customer_id",
        )
        .await
        .unwrap();
    let archived = server
        .query_rows("SELECT id, customer_id, total FROM archive_712 ORDER BY id")
        .await
        .unwrap();
    assert_eq!(
        archived,
        vec![vec!["o1", "c1", "10"], vec!["o2", "c2", "20"]]
    );
}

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
