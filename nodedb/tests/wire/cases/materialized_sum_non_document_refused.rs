// SPDX-License-Identifier: BUSL-1.1

//! `MATERIALIZED_SUM` bindings over KV, columnar, or timeseries sources must
//! be refused at DDL time rather than silently leaving balances unmaintained.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_refuses_non_document_sources() {
    let srv = TestServer::start().await;

    for (name, source_ddl) in [
        (
            "kv",
            "(key TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) WITH (engine='kv')",
        ),
        (
            "col",
            "(id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) WITH (engine='columnar')",
        ),
        (
            "ts",
            "(at TIMESTAMP TIME_KEY, account_id TEXT, amount DECIMAL) WITH (engine='timeseries')",
        ),
    ] {
        let acct = format!("acct_nondoc_{name}");
        let src = format!("post_nondoc_{name}");
        srv.exec(&format!(
            "CREATE COLLECTION {acct} (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')"
        ))
        .await
        .unwrap();
        srv.exec(&format!("CREATE COLLECTION {src} {source_ddl}"))
            .await
            .unwrap();

        srv.expect_error(
            &format!(
                "ALTER COLLECTION {acct} ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
                 SOURCE {src} ON {src}.account_id = {acct}.id VALUE {src}.amount"
            ),
            "0A000",
        )
        .await;
    }

    srv.exec(
        "CREATE COLLECTION acct_doc_ok (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "CREATE COLLECTION post_doc_ok (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
         WITH (engine='document_strict')",
    )
    .await
    .unwrap();
    srv.exec(
        "ALTER COLLECTION acct_doc_ok ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
         SOURCE post_doc_ok ON post_doc_ok.account_id = acct_doc_ok.id VALUE post_doc_ok.amount",
    )
    .await
    .unwrap();
    srv.exec("INSERT INTO acct_doc_ok (id, owner) VALUES ('acc', 'a')")
        .await
        .unwrap();
    srv.exec(
        "INSERT INTO post_doc_ok (id, account_id, amount) VALUES \
         ('e0', 'acc', 10), ('e1', 'acc', 5)",
    )
    .await
    .unwrap();
    let rows = srv
        .query_rows("SELECT balance FROM acct_doc_ok")
        .await
        .unwrap();
    assert_eq!(rows, vec![vec!["15".to_string()]]);
}
