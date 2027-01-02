// SPDX-License-Identifier: BUSL-1.1

//! An index gives a range and an ORDER BY the answer the rows give.
//!
//! Each statement runs on a collection with an index and on a twin with none.
//! The two answers must be equal: for a text that starts another text, and for
//! decimals that share their nearest `f64`.

use crate::harness::TestServer;

const ENGINES: [&str; 2] = ["document_strict", "document_schemaless"];
const TEXTS: [&str; 11] = [
    "a", "a1", "a b", "b", "a-1", "aa", "a:", "a!", "", "a~", "\u{e1}",
];
const DECIMALS: [&str; 7] = [
    "1.25",
    "2.00",
    "-3.10",
    "1234567890.1234567891",
    "1234567890.1234567899",
    "9007199254740993.00",
    "9007199254740992.00",
];

async fn seed(server: &TestServer, name: &str, engine: &str, indexed: bool) {
    let mut statements = vec![format!(
        "CREATE COLLECTION {name} (id INT PRIMARY KEY, s TEXT, d DECIMAL(28,10)) \
         WITH (engine='{engine}')"
    )];
    // The first rows reach the index through its backfill, the rest through
    // the write path.
    for (id, text) in TEXTS.iter().enumerate() {
        if indexed && id == 4 {
            statements.push(format!("CREATE INDEX {name}_s ON {name} (s)"));
            statements.push(format!("CREATE INDEX {name}_d ON {name} (d)"));
        }
        let decimal = DECIMALS.get(id).copied().unwrap_or("NULL");
        statements.push(format!(
            "INSERT INTO {name} (id, s, d) VALUES ({id}, '{text}', {decimal})"
        ));
    }
    for sql in statements {
        server.exec(&sql).await.expect(&sql);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_and_an_order_read_the_same_rows_with_an_index() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let (plain, indexed) = (format!("iko_p_{engine}"), format!("iko_i_{engine}"));
        seed(&server, &plain, engine, false).await;
        seed(&server, &indexed, engine, true).await;
        let mut questions = Vec::new();
        for op in ["=", "<", "<=", ">", ">="] {
            for text in TEXTS {
                questions.push(format!(
                    "SELECT id FROM @ WHERE s {op} '{text}' ORDER BY id"
                ));
            }
            for decimal in DECIMALS {
                questions.push(format!(
                    "SELECT id FROM @ WHERE d {op} {decimal} ORDER BY id"
                ));
            }
        }
        questions.push("SELECT id FROM @ WHERE s BETWEEN 'a' AND 'a1' ORDER BY id".to_string());
        for column in ["s", "d"] {
            for direction in ["ASC", "DESC"] {
                for limit in [1, 3, 20] {
                    questions.push(format!(
                        "SELECT {column} FROM @ WHERE {column} IS NOT NULL \
                         ORDER BY {column} {direction} LIMIT {limit}"
                    ));
                }
            }
        }
        for question in questions {
            let (with, without) = (
                question.replace('@', &indexed),
                question.replace('@', &plain),
            );
            assert_eq!(
                server.query_rows(&with).await.expect(&with),
                server.query_rows(&without).await.expect(&without),
                "{with}"
            );
        }
    }
}

/// A UNIQUE index refuses an equal decimal, admits a close one, and names the
/// value the client wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_unique_decimal_is_refused_by_value() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        for backfill in [false, true] {
            let c = format!("iku_{engine}_{backfill}");
            let create = format!(
                "CREATE COLLECTION {c} (id INT PRIMARY KEY, s TEXT, d DECIMAL(28,10)) \
                 WITH (engine='{engine}')"
            );
            let row = format!("INSERT INTO {c} (id, s, d) VALUES (1, 'foo', 1.25)");
            let indexes = [
                format!("CREATE UNIQUE INDEX {c}_s ON {c} (s)"),
                format!("CREATE UNIQUE INDEX {c}_d ON {c} (d)"),
            ];
            server.exec(&create).await.expect(&create);
            if backfill {
                server.exec(&row).await.expect(&row);
            }
            for sql in &indexes {
                server.exec(sql).await.expect(sql);
            }
            if !backfill {
                server.exec(&row).await.expect(&row);
            }
            for (values, named) in [
                ("2, 'bar', 1.25", "(value '1.25')"),
                ("2, 'bar', 1.250", "(value '1.25')"),
                ("2, 'foo', 9", "(value 'foo')"),
            ] {
                let sql = format!("INSERT INTO {c} (id, s, d) VALUES ({values})");
                let refused = server.exec(&sql).await.expect_err(&sql);
                assert!(refused.contains("23505"), "{sql}: {refused}");
                assert!(refused.contains(named), "{sql}: {refused}");
            }
            for values in [
                "3, 'c1', 1234567890.1234567891",
                "4, 'c2', 1234567890.1234567899",
            ] {
                let sql = format!("INSERT INTO {c} (id, s, d) VALUES ({values})");
                server.exec(&sql).await.expect(&sql);
            }
        }
    }
}
