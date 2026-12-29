// SPDX-License-Identifier: BUSL-1.1

//! A write gate judges the value the row stores: a decimal after it is
//! rounded to its column, and an entry type by its text.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_judges_amounts_rounded_to_their_column() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION ledger (id INT PRIMARY KEY, j TEXT, entry_type TEXT, \
         amount DECIMAL(10,2)) WITH (engine='document_strict') \
         BALANCED ON (group_key = j, debit = 'D', credit = 'C', amount = amount)",
        "INSERT INTO ledger (id, j, entry_type, amount) VALUES \
         (1, 'j', 'D', 0.03), (2, 'j', 'C', 0.01), (3, 'j', 'C', 0.02)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    // 0.036 = 0.012 + 0.024, and the column stores 0.04, 0.01 and 0.02.
    server
        .expect_error(
            "UPDATE ledger SET amount = amount * 1.2 WHERE j = 'j'",
            "23602",
        )
        .await;
    server
        .exec("UPDATE ledger SET amount = amount * 2 WHERE j = 'j'")
        .await
        .expect("a balanced update lands");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_reads_a_numeric_entry_type() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION book WITH BALANCED ON \
             (group_key = j, debit = '1', credit = '2', amount = amount)",
        )
        .await
        .expect("create");
    server
        .expect_error(
            "INSERT INTO book (id, j, entry_type, amount) VALUES ('x', 'j', 1, 50)",
            "23602",
        )
        .await;
    server
        .expect_error(
            "INSERT INTO book (id, j, entry_type, amount) VALUES ('x', 'j', '1', 'fifty')",
            "23602",
        )
        .await;
    server
        .exec(
            "INSERT INTO book (id, j, entry_type, amount) VALUES ('x', 'j', 1, 50), \
             ('y', 'j', 2, 50)",
        )
        .await
        .expect("a balanced pair lands");
}

/// `ORDER BY n + 0` reads the column `n`, and `ORDER BY n` the output `n`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_inside_a_sort_expression_is_the_input_column() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("so_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY, n INT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id, n) VALUES (1, 9), (2, 5), (3, 7)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        for (key, expected) in [("n + 0", ["-5", "-7", "-9"]), ("n", ["-9", "-7", "-5"])] {
            let sql = format!("SELECT 0 - n AS n FROM {t} ORDER BY {key}");
            assert_eq!(
                server.query_text(&sql).await.expect(&sql),
                expected,
                "{sql}"
            );
        }
    }
}
