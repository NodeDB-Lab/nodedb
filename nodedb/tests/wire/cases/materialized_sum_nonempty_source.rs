// SPDX-License-Identifier: BUSL-1.1

//! A `MATERIALIZED_SUM` binds only over a source with no rows, because the
//! rows it already holds have no backfill. The bind waits for every open
//! transaction that wrote the source.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nonempty_strict_and_schemaless_source_refuses_materialized_sum_binding() {
    let server = TestServer::start().await;

    for (suffix, source_engine) in [("strict", "document_strict"), ("sl", "document_schemaless")] {
        let target = format!("ms_ne_acct_{suffix}");
        let source = format!("ms_ne_post_{suffix}");
        server
            .exec(&format!(
                "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, owner TEXT) \
                 WITH (engine='document_strict')"
            ))
            .await
            .expect("create target");
        server
            .exec(&format!(
                "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
                 WITH (engine='{source_engine}')"
            ))
            .await
            .expect("create source");
        server
            .exec(&format!(
                "INSERT INTO {target} (id, owner) VALUES ('acc', 'alice')"
            ))
            .await
            .expect("seed target");
        server
            .exec(&format!(
                "INSERT INTO {source} (id, account_id, amount) VALUES ('e0', 'acc', 10)"
            ))
            .await
            .expect("seed source");

        let alter = format!(
            "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
             SOURCE {source} ON {source}.account_id = {target}.id VALUE {source}.amount"
        );
        server.expect_error(&alter, "0A000").await;
        let (http_status, http_body) = server.http_query(&alter).await;
        assert_eq!(http_status, 501, "http refusal: {http_body}");

        server
            .expect_error(&format!("SELECT balance FROM {target}"), "42703")
            .await;

        server
            .exec(&format!("DELETE FROM {source}"))
            .await
            .expect("empty source");
        server
            .exec(&alter)
            .await
            .expect("bind succeeds once source is empty");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binding_waits_for_an_open_transaction_that_wrote_the_source() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ms_race_acct (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create target");
    server
        .exec(
            "CREATE COLLECTION ms_race_post (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create source");
    let secret = format!("race-{}-{}", std::process::id(), "Pw1!");
    server
        .exec(&format!("CREATE USER ms_race_w PASSWORD '{secret}'"))
        .await
        .expect("create user");
    server
        .exec("GRANT ROLE readwrite TO ms_race_w")
        .await
        .expect("grant role");
    let (writer, _writer_task) = server
        .connect_as("ms_race_w", &secret)
        .await
        .expect("second connection");
    writer.simple_query("BEGIN").await.expect("begin");
    writer
        .simple_query("INSERT INTO ms_race_post (id, account_id, amount) VALUES ('e1', 'acc', 10)")
        .await
        .expect("uncommitted source row");

    let alter = "ALTER COLLECTION ms_race_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
                 SOURCE ms_race_post ON ms_race_post.account_id = ms_race_acct.id \
                 VALUE ms_race_post.amount";
    let commit = async {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        writer.simple_query("COMMIT").await
    };
    let (refused, committed) = tokio::join!(server.exec(alter), commit);
    committed.expect("the open transaction commits");
    let refused = refused.expect_err("the committed row refuses the binding");
    assert!(
        refused.contains("non-empty source collection"),
        "got: {refused}"
    );

    server
        .exec("INSERT INTO ms_race_post (id, account_id, amount) VALUES ('e2', 'acc', 5)")
        .await
        .expect("the refused binding leaves the source writable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unmaterialized_clone_source_refuses_materialized_sum_binding() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE ms_clone_src",
        "USE DATABASE ms_clone_src",
        "CREATE COLLECTION ms_cl_acct (id TEXT PRIMARY KEY, owner TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION ms_cl_post (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
         WITH (engine='document_strict')",
        "INSERT INTO ms_cl_post (id, account_id, amount) VALUES ('e1', 'acc', 10)",
        "USE DATABASE default",
        "CLONE DATABASE ms_clone_dst FROM ms_clone_src",
        "USE DATABASE ms_clone_dst",
    ] {
        server.exec(sql).await.expect(sql);
    }

    let alter = "ALTER COLLECTION ms_cl_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
                 SOURCE ms_cl_post ON ms_cl_post.account_id = ms_cl_acct.id \
                 VALUE ms_cl_post.amount";
    server.expect_error(alter, "55006").await;

    server
        .exec("ALTER DATABASE ms_clone_dst MATERIALIZE")
        .await
        .expect("materialize the clone");
    server.expect_error(alter, "0A000").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_transaction_refuses_materialized_sum_binding() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ms_tx_acct (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create target");
    server
        .exec(
            "CREATE COLLECTION ms_tx_post (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create source");

    server.exec("BEGIN").await.expect("begin");
    server
        .expect_error(
            "ALTER COLLECTION ms_tx_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
             SOURCE ms_tx_post ON ms_tx_post.account_id = ms_tx_acct.id VALUE ms_tx_post.amount",
            "25001",
        )
        .await;
    server.exec("ROLLBACK").await.expect("rollback");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn empty_source_binds_over_existing_target_and_maintains_deletes() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION ms_ok_acct (id TEXT PRIMARY KEY, owner TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create target");
    server
        .exec(
            "CREATE COLLECTION ms_ok_post (id TEXT PRIMARY KEY, account_id TEXT, amount DECIMAL) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create source");
    server
        .exec("INSERT INTO ms_ok_acct (id, owner) VALUES ('acc', 'alice')")
        .await
        .expect("seed target");
    server
        .exec(
            "ALTER COLLECTION ms_ok_acct ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
             SOURCE ms_ok_post ON ms_ok_post.account_id = ms_ok_acct.id VALUE ms_ok_post.amount",
        )
        .await
        .expect("bind over empty source");
    server
        .exec("INSERT INTO ms_ok_post (id, account_id, amount) VALUES ('e1', 'acc', 10), ('e2', 'acc', 5)")
        .await
        .expect("insert postings");
    server
        .exec("DELETE FROM ms_ok_post WHERE id = 'e1'")
        .await
        .expect("delete posting");

    let rows = server
        .query_rows("SELECT balance FROM ms_ok_acct WHERE id = 'acc'")
        .await
        .expect("select balance");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], "5");
}
