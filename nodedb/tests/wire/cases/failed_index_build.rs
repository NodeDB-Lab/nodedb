// SPDX-License-Identifier: BUSL-1.1

//! A failed `CREATE INDEX` leaves no index: not listed, not enforced, and its
//! name is free. Inside a transaction block, a failed `CREATE UNIQUE INDEX`
//! fails fast with `23505` and rolls back the whole block atomically.

use crate::harness::TestServer;

const STRICT: &str =
    " (id TEXT PRIMARY KEY, email TEXT, code TEXT) WITH (engine='document_strict')";
const SCHEMALESS: &str = "";

/// The two document engines, each with the collection it is tested on.
const DOCUMENT_ENGINES: [(&str, &str); 2] = [("fib_strict", STRICT), ("fib_free", SCHEMALESS)];

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn insert(server: &TestServer, coll: &str, id: &str, email: &str, code: &str) {
    run(
        server,
        &[&format!(
            "INSERT INTO {coll} (id, email, code) VALUES ('{id}', '{email}', '{code}')"
        )],
    )
    .await;
}

/// A collection whose two rows share an `email` and differ in `code`.
async fn seed(server: &TestServer, coll: &str, shape: &str) {
    run(server, &[&format!("CREATE COLLECTION {coll}{shape}")]).await;
    insert(server, coll, "r1", "dup@x", "c1").await;
    insert(server, coll, "r2", "dup@x", "c2").await;
}

async fn lists(server: &TestServer, index: &str) -> bool {
    server
        .query_text("SHOW INDEXES")
        .await
        .expect("SHOW INDEXES")
        .iter()
        .any(|name| name == index)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_autocommit_build_leaves_no_index() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        let ix = format!("{coll}_email");
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
                "23505",
            )
            .await;
        assert!(!lists(&server, &ix).await, "{ix} is still listed");
        insert(&server, coll, "r3", "dup@x", "c3").await;

        // The name is free: the retry builds again and fails again.
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX IF NOT EXISTS {ix} ON {coll} (email)"),
                "23505",
            )
            .await;

        run(
            &server,
            &[
                &format!("DELETE FROM {coll} WHERE id = 'r2'"),
                &format!("DELETE FROM {coll} WHERE id = 'r3'"),
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
            ],
        )
        .await;
        assert!(lists(&server, &ix).await, "{ix} is not listed");
        server
            .expect_error(
                &format!("INSERT INTO {coll} (id, email, code) VALUES ('r4', 'dup@x', 'c4')"),
                "23505",
            )
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_build_at_commit_leaves_no_index() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        let ix = format!("{coll}_email");
        run(&server, &["BEGIN"]).await;
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
                "23505",
            )
            .await;
        run(&server, &["ROLLBACK"]).await;
        assert!(!lists(&server, &ix).await, "{ix} is still listed");
        insert(&server, coll, "r3", "dup@x", "c3").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_build_in_a_block_does_not_stop_the_next_build() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        let failed = format!("{coll}_email");
        let built = format!("{coll}_code");
        run(&server, &["BEGIN"]).await;
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {failed} ON {coll} (email)"),
                "23505",
            )
            .await;
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {built} ON {coll} (code)"),
                "25P02",
            )
            .await;
        run(&server, &["ROLLBACK"]).await;
        assert!(!lists(&server, &failed).await, "{failed} is still listed");
        assert!(
            !lists(&server, &built).await,
            "{built} must be rolled back with the aborted block"
        );

        run(
            &server,
            &[
                "BEGIN",
                &format!("CREATE UNIQUE INDEX {built} ON {coll} (code)"),
                "COMMIT",
            ],
        )
        .await;
        assert!(lists(&server, &built).await, "{built} is not listed");
        server
            .expect_error(
                &format!("INSERT INTO {coll} (id, email, code) VALUES ('r3', 'new@x', 'c1')"),
                "23505",
            )
            .await;
        insert(&server, coll, "r4", "dup@x", "c4").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_build_on_a_collection_of_the_same_block_leaves_no_index() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        run(&server, &["BEGIN"]).await;
        seed(&server, coll, shape).await;
        let ix = format!("{coll}_email");
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
                "23505",
            )
            .await;
        run(&server, &["ROLLBACK"]).await;
        assert!(!lists(&server, &ix).await, "{ix} is still listed");
        assert!(
            server
                .exec(&format!("SELECT id FROM {coll}"))
                .await
                .is_err(),
            "{coll} must not exist after ROLLBACK of the failed block"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_index_stays_absent_after_a_kill() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {coll}_email ON {coll} (email)"),
                "23505",
            )
            .await;
    }

    let (server, dir) = server.take_dir();
    // Dropping the server kills the process with no shutdown.
    drop(server);
    let (restarted, _dir) = TestServer::open_on_path(dir).await;

    for (coll, _) in DOCUMENT_ENGINES {
        let ix = format!("{coll}_email");
        assert!(!lists(&restarted, &ix).await, "{ix} came back");
        insert(&restarted, coll, "r3", "dup@x", "c3").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn if_not_exists_accepts_an_index_the_same_block_creates() {
    let server = TestServer::start().await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        let ix = format!("{coll}_code");
        run(
            &server,
            &[
                "BEGIN",
                &format!("CREATE INDEX {ix} ON {coll} (code)"),
                &format!("CREATE INDEX IF NOT EXISTS {ix} ON {coll} (code)"),
                "COMMIT",
            ],
        )
        .await;
        assert!(lists(&server, &ix).await, "{ix} is not listed");
    }
}

/// The backfill applied and the flip to `Ready` fails: the engine holds the
/// index, and the removal takes it out of the engine too.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_that_fails_after_its_backfill_leaves_no_index() {
    let server = TestServer::start_with_failpoints(
        "create_index::before_mark_ready=fail(injected ready failure)",
    )
    .await;
    for (coll, shape) in DOCUMENT_ENGINES {
        run(&server, &[&format!("CREATE COLLECTION {coll}{shape}")]).await;
        insert(&server, coll, "r1", "a@x", "c1").await;
        let ix = format!("{coll}_email");
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
                "injected ready failure",
            )
            .await;
        assert!(!lists(&server, &ix).await, "{ix} is still listed");
        insert(&server, coll, "r2", "a@x", "c2").await;
        server
            .expect_error(&format!("DROP INDEX {ix}"), "42704")
            .await;
    }

    run(
        &server,
        &[
            "CREATE COLLECTION fib_kv (key TEXT PRIMARY KEY) WITH (engine='kv')",
            "INSERT INTO fib_kv (key, bucket) VALUES ('k1', 'a')",
        ],
    )
    .await;
    server
        .expect_error(
            "CREATE INDEX fib_kv_bucket ON fib_kv (bucket)",
            "injected ready failure",
        )
        .await;
    assert!(!lists(&server, "fib_kv_bucket").await);
    server
        .expect_error("DROP INDEX fib_kv_bucket", "42704")
        .await;
    let rows = server
        .query_text("SELECT key FROM fib_kv WHERE bucket = 'a'")
        .await
        .expect("the rows stay readable");
    assert_eq!(rows, vec!["k1".to_string()]);
}

/// The removal fails too: the error names the `DROP INDEX` that finishes it,
/// and the `Building` index never answers `IF NOT EXISTS` with success.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_removal_leaves_a_building_index_that_drop_index_removes() {
    let server = TestServer::start_with_failpoints(
        "create_index::before_failed_build_removal=fail(injected removal failure)",
    )
    .await;
    for (coll, shape) in DOCUMENT_ENGINES {
        seed(&server, coll, shape).await;
        let ix = format!("{coll}_email");
        let error = server
            .exec(&format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"))
            .await
            .expect_err("a UNIQUE build over duplicates fails");
        for part in [
            "23505",
            "injected removal failure",
            &format!("run DROP INDEX {ix}"),
        ] {
            assert!(error.contains(part), "{part} is not in: {error}");
        }
        assert!(lists(&server, &ix).await, "{ix} is not listed");
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX IF NOT EXISTS {ix} ON {coll} (email)"),
                "55000",
            )
            .await;
        server
            .expect_error(
                &format!("CREATE UNIQUE INDEX {ix} ON {coll} (email)"),
                "42710",
            )
            .await;
        run(&server, &[&format!("DROP INDEX {ix}")]).await;
        assert!(!lists(&server, &ix).await, "{ix} is still listed");
    }
}
