// SPDX-License-Identifier: BUSL-1.1

//! An index never changes the rows an equality finds.
//!
//! Numbers that are equal file under one index text, whatever their type and
//! scale: a DECIMAL `1.10` answers to `1.1`, and a FLOAT `2.0` to `2`. The
//! rule holds for rows stored before the index, for rows written after it,
//! inside a transaction, and for a UNIQUE index.

use crate::harness::TestServer;

const ENGINES: [&str; 2] = ["document_strict", "document_schemaless"];

async fn ids(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row[0].clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_equality_finds_the_same_rows_with_an_index() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let c = format!("ixn_{engine}");
        let create = format!(
            "CREATE COLLECTION {c} (id INT PRIMARY KEY, d DECIMAL(10,2), p DECIMAL, f FLOAT, \
             t TEXT) WITH (engine='{engine}')"
        );
        let insert = format!(
            "INSERT INTO {c} (id, d, p, f, t) VALUES \
             (1, 1.10, 1.10, 2.0, '1.10'), (2, 2.00, 2, 0.1, '1.1'), (3, -0.50, 0.00, 1e20, 'x')"
        );
        for sql in [create, insert] {
            server.exec(&sql).await.expect(&sql);
        }
        let questions = [
            ("d = 1.10", vec!["1"]),
            ("d = 1.1", vec!["1"]),
            ("d = 2", vec!["2"]),
            ("d IN (2.0, -0.5)", vec!["2", "3"]),
            ("p = 1.1", vec!["1"]),
            ("p = 2.00", vec!["2"]),
            ("p = 0", vec!["3"]),
            ("f = 2", vec!["1"]),
            ("f = 2.0", vec!["1"]),
            ("f = 0.1", vec!["2"]),
            ("f = 1e20", vec!["3"]),
            ("t = '1.10'", vec!["1"]),
            ("t = '1.1'", vec!["2"]),
        ];
        for step in ["no index", "backfilled", "rewritten"] {
            if step == "backfilled" {
                for column in ["d", "p", "f", "t"] {
                    let sql = format!("CREATE INDEX {c}_{column} ON {c} ({column})");
                    server.exec(&sql).await.expect(&sql);
                }
            }
            if step == "rewritten" {
                for sql in [
                    format!("UPDATE {c} SET d = d + 1, p = p + 1, f = f + 1, t = t || '!'"),
                    format!(
                        "UPDATE {c} SET d = d - 1, p = p - 1, f = f - 1, t = replace(t, '!', '')"
                    ),
                ] {
                    server.exec(&sql).await.expect(&sql);
                }
            }
            for (question, expected) in &questions {
                // Adding 1 to `0.1` or `1e20` and taking it away rounds.
                if step == "rewritten" && (question.contains("0.1") || question.contains("1e20")) {
                    continue;
                }
                let sql = format!("SELECT id FROM {c} WHERE {question} ORDER BY id");
                assert_eq!(&ids(&server, &sql).await, expected, "{step}: {sql}");
            }
        }
    }
}

/// A join narrows a side by an index on its filtered column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_side_filtered_on_an_indexed_number_keeps_its_rows() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (c, u) = (format!("ixj_{engine}"), format!("ixk_{engine}"));
        for sql in [
            format!(
                "CREATE COLLECTION {c} (id INT PRIMARY KEY, k INT, p DECIMAL, f FLOAT) \
                 WITH (engine='{engine}')"
            ),
            format!("CREATE COLLECTION {u} (id INT PRIMARY KEY, k INT) WITH (engine='{engine}')"),
            format!("CREATE INDEX {c}_p ON {c} (p)"),
            format!("CREATE INDEX {c}_f ON {c} (f)"),
            format!("INSERT INTO {c} (id, k, p, f) VALUES (1, 7, 1.10, 2.0), (2, 8, 2.00, 0.5)"),
            format!("INSERT INTO {u} (id, k) VALUES (10, 7), (20, 8)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (question, expected) in [
            ("t.p = 1.10", "10"),
            ("t.p = 2", "20"),
            ("t.f = 2", "10"),
            ("t.f = 0.50", "20"),
        ] {
            let sql = format!("SELECT u.id FROM {c} t JOIN {u} u ON t.k = u.k WHERE {question}");
            assert_eq!(ids(&server, &sql).await, [expected], "{sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_and_a_unique_index_read_equal_numbers_as_one() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let c = format!("ixu_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {c} (id INT PRIMARY KEY, p DECIMAL, f FLOAT) \
                 WITH (engine='{engine}')"
            ),
            format!("CREATE UNIQUE INDEX {c}_p ON {c} (p)"),
            format!("CREATE INDEX {c}_f ON {c} (f)"),
            format!("INSERT INTO {c} (id, p, f) VALUES (1, 1.10, 2.0)"),
            "BEGIN".to_string(),
            format!("INSERT INTO {c} (id, p, f) VALUES (2, 3.50, 2.0)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (question, expected) in [("p = 3.5", vec!["2"]), ("f = 2", vec!["1", "2"])] {
            let sql = format!("SELECT id FROM {c} WHERE {question} ORDER BY id");
            assert_eq!(ids(&server, &sql).await, expected, "{sql}");
        }
        server.exec("COMMIT").await.expect("commit");
        for value in ["1.1", "1.100", "3.5"] {
            let sql = format!("INSERT INTO {c} (id, p, f) VALUES (9, {value}, 0.5)");
            let refused = server.exec(&sql).await.expect_err(&sql);
            assert!(refused.contains("23505"), "{sql}: {refused}");
        }
    }
}

/// A vector search gates its candidates by an index on the filtered column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_search_filtered_on_an_indexed_number_keeps_its_rows() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let c = format!("ixv_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {c} (id INT PRIMARY KEY, p DECIMAL, f FLOAT, emb VECTOR(3)) \
                 WITH (engine='{engine}')"
            ),
            format!("CREATE VECTOR INDEX {c}_emb ON {c} (emb) METRIC l2 DIM 3"),
            format!("CREATE INDEX {c}_p ON {c} (p)"),
            format!("CREATE INDEX {c}_f ON {c} (f)"),
            format!(
                "INSERT INTO {c} (id, p, f, emb) VALUES \
                 (1, 1.10, 2.0, ARRAY[1.0, 0.0, 0.0]), (2, 2.00, 0.5, ARRAY[0.0, 1.0, 0.0])"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (question, expected) in [("p = 1.10", "1"), ("p = 2", "2"), ("f = 2", "1")] {
            let sql = format!(
                "SELECT id FROM {c} WHERE {question} \
                 ORDER BY vector_distance(emb, ARRAY[0.0, 1.0, 0.0]) LIMIT 5"
            );
            assert_eq!(ids(&server, &sql).await, [expected], "{sql}");
        }
    }
}
