// SPDX-License-Identifier: BUSL-1.1

//! Two transaction blocks that write one schema target. The second COMMIT
//! refuses, so it never overwrites what the first one committed.

use crate::harness::TestServer;

async fn run(client: &tokio_postgres::Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// Buffer `first` and `second` in two open blocks, commit them in that order,
/// and return the SQLSTATE the second COMMIT answers.
async fn second_commit(server: &TestServer, first: &str, second: &str) -> Option<String> {
    let (a, _a_task) = server.connect_as("nodedb", "nodedb").await.unwrap();
    let (b, _b_task) = server.connect_as("nodedb", "nodedb").await.unwrap();
    run(&a, "BEGIN").await;
    run(&a, first).await;
    run(&b, "BEGIN").await;
    run(&b, second).await;
    run(&a, "COMMIT").await;
    let error = b.simple_query("COMMIT").await.err()?;
    Some(error.code().expect("a SQLSTATE").code().to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_vector_indexes_on_one_field_do_not_both_commit() {
    let server = TestServer::start().await;
    server
        .exec("CREATE COLLECTION vrace (id TEXT PRIMARY KEY)")
        .await
        .unwrap();
    let state = second_commit(
        &server,
        "CREATE VECTOR INDEX vrace_a ON vrace METRIC l2 DIM 3",
        "CREATE VECTOR INDEX vrace_b ON vrace METRIC cosine DIM 3",
    )
    .await;
    assert_eq!(state.as_deref(), Some("42710"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_secondary_indexes_on_one_collection_do_not_overwrite_each_other() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION irace (id TEXT PRIMARY KEY, v INT, w INT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    let state = second_commit(
        &server,
        "CREATE INDEX irace_v ON irace(v)",
        "CREATE INDEX irace_w ON irace(w)",
    )
    .await;
    assert_eq!(state.as_deref(), Some("40001"));
    // The refused block retries and both indexes exist.
    server
        .exec("CREATE INDEX irace_w ON irace(w)")
        .await
        .unwrap();
    let indexes = server.query_text("SHOW INDEXES").await.unwrap();
    for name in ["irace_v", "irace_w"] {
        assert!(indexes.iter().any(|i| i == name), "{name}: {indexes:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_index_name_on_two_collections_does_not_commit_twice() {
    let server = TestServer::start().await;
    for name in ["nrace_a", "nrace_b"] {
        server
            .exec(&format!(
                "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, v INT) \\
                 WITH (engine='document_strict')"
            ))
            .await
            .unwrap();
    }
    let state = second_commit(
        &server,
        "CREATE INDEX nrace_idx ON nrace_a(v)",
        "CREATE INDEX nrace_idx ON nrace_b(v)",
    )
    .await;
    assert_eq!(state.as_deref(), Some("42710"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_column_adds_on_one_collection_keep_the_first() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION arace (id TEXT PRIMARY KEY, v INT) \\
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    let state = second_commit(
        &server,
        "ALTER COLLECTION arace ADD COLUMN aa INT",
        "ALTER COLLECTION arace ADD COLUMN bb INT",
    )
    .await;
    assert_eq!(state.as_deref(), Some("40001"));
    server
        .exec("INSERT INTO arace (id, v, aa) VALUES ('1', 1, 2)")
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_block_alters_and_indexes_one_collection() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION orace (id TEXT PRIMARY KEY, v INT) \\
         WITH (engine='document_strict')",
        "BEGIN",
        "ALTER COLLECTION orace ADD COLUMN aa INT",
        "ALTER COLLECTION orace ADD COLUMN bb INT",
        "CREATE INDEX orace_v ON orace(v)",
        "COMMIT",
        "INSERT INTO orace (id, v, aa, bb) VALUES ('1', 1, 2, 3)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Each row is `(setup, first, second)`. `first` commits before `second`, so
/// the second COMMIT refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_never_writes_back_a_record_another_commit_changed() {
    let server = TestServer::start().await;
    let cases: &[(&[&str], &str, &str)] = &[
        (
            &["CREATE TYPE st_type AS ENUM ('a')"],
            "ALTER TYPE st_type ADD VALUE 'bb'",
            "ALTER TYPE st_type ADD VALUE 'cc'",
        ),
        (
            &["CREATE FUNCTION st_fn(x INT) RETURNS INT AS SELECT x + 1"],
            "DROP FUNCTION st_fn",
            "CREATE OR REPLACE FUNCTION st_fn(x INT) RETURNS INT AS SELECT x + 2",
        ),
        (
            &["CREATE SCHEDULE st_sch CRON '0 3 * * *' AS BEGIN RETURN 1; END"],
            "DROP SCHEDULE st_sch",
            "ALTER SCHEDULE st_sch DISABLE",
        ),
        (
            &["CREATE USER st_user WITH PASSWORD 'pw-old-12345' ROLE readonly"],
            "DROP USER st_user",
            "ALTER USER st_user SET ROLE readwrite",
        ),
        (
            &["CREATE ROLE st_role"],
            "DROP ROLE st_role",
            "ALTER ROLE st_role SET INHERIT readonly",
        ),
        (
            &["CREATE COLLECTION st_coll (id TEXT PRIMARY KEY, v INT) \
               WITH (engine='document_strict')"],
            "DROP COLLECTION st_coll",
            "ALTER COLLECTION st_coll ADD COLUMN aa INT",
        ),
    ];
    for (setup, first, second) in cases {
        for sql in *setup {
            server
                .exec(sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let state = second_commit(&server, first, second).await;
        assert_eq!(state.as_deref(), Some("40001"), "{first} then {second}");
    }
}

/// The second block drops an object that the first one starts to depend on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_buffered_drop_sees_a_dependent_another_commit_created() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION dd_coll (id TEXT PRIMARY KEY, v INT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION dd_log (id TEXT PRIMARY KEY)",
        "CREATE TYPE dd_type AS ENUM ('a')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (first, second) in [
        (
            "CREATE TRIGGER dd_trg AFTER INSERT ON dd_coll FOR EACH ROW \
             BEGIN INSERT INTO dd_log (id) VALUES (NEW.id); END",
            "DROP COLLECTION dd_coll",
        ),
        (
            "CREATE COLLECTION dd_user (id TEXT PRIMARY KEY, t dd_type) \
             WITH (engine='document_strict')",
            "DROP TYPE dd_type",
        ),
    ] {
        let state = second_commit(&server, first, second).await;
        assert_eq!(state.as_deref(), Some("40001"), "{first} then {second}");
    }
    // A block that drops the dependent itself still commits.
    for sql in [
        "BEGIN",
        "DROP TRIGGER dd_trg",
        "DROP COLLECTION dd_coll",
        "COMMIT",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_builds_on_its_own_schema_changes() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE TYPE ob_type AS ENUM ('a')",
        "CREATE SCHEDULE ob_sch CRON '0 3 * * *' AS BEGIN RETURN 1; END",
        "BEGIN",
        "ALTER TYPE ob_type ADD VALUE 'bb'",
        "ALTER TYPE ob_type ADD VALUE 'cc'",
        "DROP SCHEDULE ob_sch",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    server
        .exec("ALTER SCHEDULE ob_sch DISABLE")
        .await
        .expect_err("the block dropped the schedule");
    server.exec("ROLLBACK").await.unwrap();

    for sql in [
        "BEGIN",
        "ALTER TYPE ob_type ADD VALUE 'bb'",
        "ALTER TYPE ob_type ADD VALUE 'cc'",
        "COMMIT",
        "BEGIN",
        "DROP TYPE ob_type",
        "ROLLBACK",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let types = server.query_rows("SHOW TYPES").await.unwrap();
    assert!(
        types
            .iter()
            .any(|row| row[0] == "ob_type" && row[2] == "a, bb, cc"),
        "{types:?}"
    );
}
