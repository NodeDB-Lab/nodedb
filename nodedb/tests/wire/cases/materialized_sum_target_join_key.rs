// SPDX-License-Identifier: BUSL-1.1

//! `MATERIALIZED_SUM ... ON` names the row key of the target, in either side
//! order. Maintenance addresses the target row by that key, so a join on any
//! other column is refused and stores nothing. Each test is one target kind.

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

fn bind(target: &str, source: &str, on: &str) -> String {
    format!(
        "ALTER COLLECTION {target} ADD COLUMN balance DECIMAL MATERIALIZED_SUM \
         SOURCE {source} ON {on} VALUE {source}.amount"
    )
}

/// `sql` answers `sqlstate`, and the error holds every text of `named`.
async fn refused(server: &TestServer, sql: &str, sqlstate: &str, named: &[&str]) {
    let error = match server.exec(sql).await {
        Ok(()) => panic!("{sql}: must be refused"),
        Err(error) => error,
    };
    assert!(
        error.contains(&format!("(SQLSTATE {sqlstate})")),
        "{sql}: expected SQLSTATE {sqlstate}, got {error}"
    );
    for text in named {
        assert!(error.contains(text), "{sql}: no {text:?} in {error}");
    }
}

/// The posting of 10 for `acct` credits exactly the row `where_clause` picks.
async fn assert_credit(server: &TestServer, target: &str, source: &str, where_clause: &str) {
    let rows = server
        .query_text(&format!(
            "SELECT balance FROM {target} WHERE {where_clause}"
        ))
        .await
        .unwrap_or_else(|error| panic!("read {source} total: {error}"));
    assert_eq!(rows, ["10"], "{target}: one posting of 10");
}

async fn create_source(server: &TestServer, source: &str) {
    run(
        server,
        &[&format!(
            "CREATE COLLECTION {source} (id TEXT PRIMARY KEY, acct TEXT, amount DECIMAL) \
             WITH (engine='document_strict')"
        )],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_target_joins_on_its_declared_key_in_either_order() {
    let server = TestServer::start().await;
    create_source(&server, "jk_st_post").await;
    run(
        &server,
        &["CREATE COLLECTION jk_st (id TEXT PRIMARY KEY, acct TEXT) \
           WITH (engine='document_strict')"],
    )
    .await;

    for on in [
        "jk_st_post.acct = jk_st.acct",
        "jk_st.acct = jk_st_post.acct",
        "jk_st_post.acct = jk_st.nope",
    ] {
        refused(
            &server,
            &bind("jk_st", "jk_st_post", on),
            "0A000",
            &["the row key is 'id'"],
        )
        .await;
    }
    for on in [
        "jk_st_post.acct = zz.id",
        "zz.acct = jk_st.id",
        "jk_st_post.acct = jk_st_post.id",
        "jk_st.acct = jk_st.id",
        "jk_st.id = acct",
        "acct = id",
    ] {
        refused(&server, &bind("jk_st", "jk_st_post", on), "42601", &[on]).await;
    }
    refused(&server, "SELECT balance FROM jk_st", "42703", &[]).await;

    run(
        &server,
        &[
            &bind("jk_st", "jk_st_post", "jk_st.id = jk_st_post.acct"),
            "INSERT INTO jk_st (id, acct) VALUES ('k1', 'zz'), ('zz', 'k1')",
            "INSERT INTO jk_st_post (id, acct, amount) VALUES ('p1', 'k1', 10)",
        ],
    )
    .await;
    assert_credit(&server, "jk_st", "jk_st_post", "id = 'k1'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_target_with_no_declared_key_is_refused() {
    let server = TestServer::start().await;
    create_source(&server, "jk_nk_post").await;
    run(
        &server,
        &["CREATE COLLECTION jk_nk (id TEXT, owner TEXT) WITH (engine='document_strict')"],
    )
    .await;

    refused(
        &server,
        &bind("jk_nk", "jk_nk_post", "jk_nk_post.acct = jk_nk.id"),
        "0A000",
        &["jk_nk.id", "has no declared PRIMARY KEY"],
    )
    .await;
    refused(&server, "SELECT balance FROM jk_nk", "42703", &[]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_target_with_a_declared_key_joins_on_it() {
    let server = TestServer::start().await;
    create_source(&server, "jk_sk_post").await;
    run(
        &server,
        &[
            "CREATE COLLECTION jk_sk (code TEXT PRIMARY KEY, name TEXT) \
           WITH (engine='document_schemaless')",
        ],
    )
    .await;

    refused(
        &server,
        &bind("jk_sk", "jk_sk_post", "jk_sk_post.acct = jk_sk.id"),
        "0A000",
        &["jk_sk.id", "the row key is 'code'"],
    )
    .await;

    run(
        &server,
        &[
            &bind("jk_sk", "jk_sk_post", "jk_sk_post.acct = jk_sk.code"),
            "INSERT INTO jk_sk (code, name) VALUES ('k1', 'alice')",
            "INSERT INTO jk_sk_post (id, acct, amount) VALUES ('p1', 'k1', 10)",
        ],
    )
    .await;
    assert_credit(&server, "jk_sk", "jk_sk_post", "code = 'k1'").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn schemaless_target_with_no_declared_key_joins_on_id() {
    let server = TestServer::start().await;
    create_source(&server, "jk_sl_post").await;
    run(&server, &["CREATE COLLECTION jk_sl"]).await;

    refused(
        &server,
        &bind("jk_sl", "jk_sl_post", "jk_sl_post.acct = jk_sl.name"),
        "0A000",
        &["jk_sl.name", "the row key is 'id'"],
    )
    .await;

    run(
        &server,
        &[
            &bind("jk_sl", "jk_sl_post", "jk_sl_post.acct = jk_sl.id"),
            "INSERT INTO jk_sl (id, name) VALUES ('k1', 'alice')",
            "INSERT INTO jk_sl_post (id, acct, amount) VALUES ('p1', 'k1', 10)",
        ],
    )
    .await;
    assert_credit(&server, "jk_sl", "jk_sl_post", "id = 'k1'").await;
}
