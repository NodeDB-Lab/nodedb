// SPDX-License-Identifier: BUSL-1.1

//! A spatial read inside a transaction block returns each row the block sees
//! once, at the values the block sees. A plain scan of the same block is the
//! reference: both reads name the same rows.

use super::spatial_rows_fixture::{
    COLUMNAR_FAMILY, ENGINES, HOME, create, insert, matched, rows, run,
};
use crate::harness::TestServer;

/// Keeps rows in the memtable.
const LARGE_FLUSH: usize = 65_536;
/// Flushes after every second row, so committed rows sit in segments.
const SMALL_FLUSH: usize = 2;

/// Check the spatial read and the plain scan of `name` against `expected`.
async fn assert_rows(server: &TestServer, name: &str, step: &str, expected: &[&str]) {
    let mut scanned = rows(server, &format!("SELECT id, n FROM {name}")).await;
    scanned.sort();
    assert_eq!(scanned, expected, "{name}, {step}: plain scan");
    assert_eq!(
        matched(server, name).await,
        expected,
        "{name}, {step}: spatial read"
    );
}

/// Rows `b` and `a` of a collection where `b` was `a` before a key change.
async fn seed_reused_key(server: &TestServer, name: &str) {
    insert(server, name, "a", 1).await;
    run(
        server,
        &format!("UPDATE {name} SET id = 'b' WHERE id = 'a'"),
    )
    .await;
    insert(server, name, "a", 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_write_after_a_key_change_touches_its_own_row_only() {
    for flush in [LARGE_FLUSH, SMALL_FLUSH] {
        let server = TestServer::start_with_columnar_flush_threshold(flush).await;
        for engine in COLUMNAR_FAMILY {
            let name = format!("sib_key_{engine}");
            create(&server, &name, engine).await;
            seed_reused_key(&server, &name).await;
            assert_rows(&server, &name, "seeded", &["a:2", "b:1"]).await;

            for (write, expected) in [
                (
                    format!("UPDATE {name} SET n = 9 WHERE id = 'a'"),
                    &["a:9", "b:1"][..],
                ),
                (
                    format!("UPDATE {name} SET n = 9 WHERE id = 'b'"),
                    &["a:2", "b:9"][..],
                ),
                (format!("DELETE FROM {name} WHERE id = 'a'"), &["b:1"][..]),
                (format!("DELETE FROM {name} WHERE id = 'b'"), &["a:2"][..]),
            ] {
                run(&server, "BEGIN").await;
                run(&server, &write).await;
                assert_rows(&server, &name, &write, expected).await;
                run(&server, "ROLLBACK").await;
            }

            // Each write stages its own row.
            run(&server, "BEGIN").await;
            run(&server, &format!("UPDATE {name} SET n = 7 WHERE id = 'b'")).await;
            run(&server, &format!("UPDATE {name} SET n = 9 WHERE id = 'a'")).await;
            assert_rows(&server, &name, "both updated", &["a:9", "b:7"]).await;
            run(&server, "COMMIT").await;
            assert_rows(&server, &name, "both committed", &["a:9", "b:7"]).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_change_and_a_new_row_under_the_old_key_are_two_rows_in_the_block() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("sib_rekey_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;

        run(&server, "BEGIN").await;
        run(
            &server,
            &format!("UPDATE {name} SET id = 'b' WHERE id = 'a'"),
        )
        .await;
        assert_rows(&server, &name, "key changed", &["b:1"]).await;
        insert(&server, &name, "a", 2).await;
        run(&server, &format!("UPDATE {name} SET n = 9 WHERE id = 'a'")).await;
        assert_rows(&server, &name, "old key reused", &["a:9", "b:1"]).await;
        run(&server, "COMMIT").await;
        assert_rows(&server, &name, "committed", &["a:9", "b:1"]).await;
    }
}

/// The schemaless engine is in the LIMIT cases: without one, its block reads
/// need no more than the surrogate match.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_reads_its_own_spatial_writes() {
    let server = TestServer::start().await;
    for engine in ["spatial", "columnar", "document_strict"] {
        let name = format!("sib_own_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        insert(&server, &name, "deadbeef", 2).await;

        for (write, expected) in [
            (
                format!("UPDATE {name} SET n = 7 WHERE id = 'a'"),
                &["a:7", "deadbeef:2"][..],
            ),
            (
                format!("UPDATE {name} SET loc = ST_Point(50, 50) WHERE id = 'a'"),
                &["deadbeef:2"][..],
            ),
            (
                format!("INSERT INTO {name} (id, n, loc) VALUES ('c', 3, {HOME})"),
                &["a:1", "c:3", "deadbeef:2"][..],
            ),
            (
                format!("UPSERT INTO {name} (id, n, loc) VALUES ('a', 8, {HOME})"),
                &["a:8", "deadbeef:2"][..],
            ),
            (
                format!("DELETE FROM {name} WHERE id = 'a'"),
                &["deadbeef:2"][..],
            ),
        ] {
            run(&server, "BEGIN").await;
            run(&server, &write).await;
            assert_eq!(matched(&server, &name).await, expected, "{name}: {write}");
            run(&server, "ROLLBACK").await;
        }
        assert_rows(&server, &name, "rolled back", &["a:1", "deadbeef:2"]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_savepoint_rollback_restores_the_spatial_rows_of_the_savepoint() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("sib_savepoint_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        insert(&server, &name, "b", 2).await;

        run(&server, "BEGIN").await;
        run(&server, &format!("UPDATE {name} SET n = 7 WHERE id = 'a'")).await;
        run(&server, "SAVEPOINT s").await;
        run(&server, &format!("UPDATE {name} SET n = 8 WHERE id = 'a'")).await;
        run(&server, &format!("DELETE FROM {name} WHERE id = 'b'")).await;
        insert(&server, &name, "c", 3).await;
        assert_rows(&server, &name, "past the savepoint", &["a:8", "c:3"]).await;
        run(&server, "ROLLBACK TO SAVEPOINT s").await;
        assert_rows(&server, &name, "at the savepoint", &["a:7", "b:2"]).await;
        run(&server, "COMMIT").await;
        assert_rows(&server, &name, "committed", &["a:7", "b:2"]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_truncate_in_a_block_leaves_the_rows_written_after_it() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("sib_truncate_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        insert(&server, &name, "b", 2).await;

        run(&server, "BEGIN").await;
        run(&server, &format!("TRUNCATE {name}")).await;
        assert_rows(&server, &name, "truncated", &[]).await;
        insert(&server, &name, "a", 5).await;
        assert_rows(&server, &name, "written after", &["a:5"]).await;
        run(&server, "ROLLBACK").await;
        assert_rows(&server, &name, "rolled back", &["a:1", "b:2"]).await;

        run(&server, "BEGIN").await;
        run(&server, &format!("TRUNCATE {name}")).await;
        insert(&server, &name, "a", 5).await;
        run(&server, "COMMIT").await;
        assert_rows(&server, &name, "committed", &["a:5"]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_upsert_leaves_one_spatial_row_per_key() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("sib_upsert_{engine}");
        create(&server, &name, engine).await;
        for n in [1, 2] {
            run(
                &server,
                &format!("UPSERT INTO {name} (id, n, loc) VALUES ('a', {n}, {HOME})"),
            )
            .await;
        }
        assert_rows(&server, &name, "autocommit", &["a:2"]).await;

        run(&server, "BEGIN").await;
        for (id, n) in [("a", 3), ("b", 4), ("b", 5)] {
            run(
                &server,
                &format!("UPSERT INTO {name} (id, n, loc) VALUES ('{id}', {n}, {HOME})"),
            )
            .await;
        }
        assert_rows(&server, &name, "in the block", &["a:3", "b:5"]).await;
        run(&server, "COMMIT").await;
        assert_rows(&server, &name, "committed", &["a:3", "b:5"]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_one_spatial_row_per_key() {
    for flush in [LARGE_FLUSH, SMALL_FLUSH] {
        let server = TestServer::start_with_columnar_flush_threshold(flush).await;
        for engine in COLUMNAR_FAMILY {
            let name = format!("sib_restart_{engine}");
            create(&server, &name, engine).await;
            insert(&server, &name, "a", 1).await;
            run(
                &server,
                &format!("UPDATE {name} SET id = 'b' WHERE id = 'a'"),
            )
            .await;
            run(&server, "BEGIN").await;
            run(&server, &format!("UPDATE {name} SET n = 9 WHERE id = 'b'")).await;
            insert(&server, &name, "c", 3).await;
            run(&server, "COMMIT").await;

            let keyed = format!("sib_restart_int_{engine}");
            run(
                &server,
                &format!(
                    "CREATE COLLECTION {keyed} (id INT PRIMARY KEY, n INT, \
                     loc GEOMETRY SPATIAL_INDEX) WITH (engine='{engine}')"
                ),
            )
            .await;
            run(
                &server,
                &format!(
                    "INSERT INTO {keyed} (id, n, loc) VALUES (1, 10, {HOME}), (2, 20, {HOME})"
                ),
            )
            .await;
        }

        let (server, dir) = server.take_dir();
        server.graceful_shutdown().await;
        let (server, _dir) =
            TestServer::open_on_path_with_columnar_flush_threshold(dir, flush).await;

        for engine in COLUMNAR_FAMILY {
            let name = format!("sib_restart_{engine}");
            assert_rows(&server, &name, "restarted", &["b:9", "c:3"]).await;
            let keyed = format!("sib_restart_int_{engine}");
            assert_rows(&server, &keyed, "restarted", &["1:10", "2:20"]).await;

            // A block reads the restored rows by the same key.
            run(&server, "BEGIN").await;
            run(&server, &format!("DELETE FROM {name} WHERE id = 'b'")).await;
            assert_rows(&server, &name, "deleted in a block", &["c:3"]).await;
            run(&server, "ROLLBACK").await;
        }
    }
}
