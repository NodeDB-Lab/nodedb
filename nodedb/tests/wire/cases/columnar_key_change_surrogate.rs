// SPDX-License-Identifier: BUSL-1.1

//! A columnar or spatial row whose primary key changes takes the surrogate of
//! its new key. A new row under the old key is then a row of its own in every
//! index, and both rows survive a restart.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::spatial_rows_fixture::{COLUMNAR_FAMILY, rows, run};
use crate::harness::{TestDataDir, TestServer};

/// Keeps rows in the memtable.
const LARGE_FLUSH: usize = 65_536;
/// Flushes after every second row, so committed rows sit in segments.
const SMALL_FLUSH: usize = 2;

/// The word and the vector of row `n`: rows 1 to 4 share neither.
const SIGNS: [(&str, &str); 4] = [
    ("alpha", "ARRAY[1.0, 0.0]"),
    ("beta", "ARRAY[0.0, 1.0]"),
    ("gamma", "ARRAY[-1.0, 0.0]"),
    ("delta", "ARRAY[0.0, -1.0]"),
];

async fn create(server: &TestServer, name: &str, engine: &str) {
    // The spatial engine refuses a collection without a geometry column.
    let geometry = if engine == "spatial" {
        ", loc GEOMETRY SPATIAL_INDEX"
    } else {
        ""
    };
    for sql in [
        format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INT, title TEXT, emb VECTOR(2){geometry}) \
             WITH (engine = '{engine}')"
        ),
        format!("CREATE VECTOR INDEX idx_{name}_v ON {name} (emb) METRIC cosine DIM 2"),
        format!("CREATE SEARCH INDEX idx_{name}_t ON {name} FIELDS title ANALYZER 'standard'"),
    ] {
        run(server, &sql).await;
    }
}

/// Insert row `id` with number `n` and the signs of `n`.
async fn insert(server: &TestServer, name: &str, id: &str, n: usize) {
    let (word, vector) = SIGNS[n - 1];
    run(
        server,
        &format!("INSERT INTO {name} (id, n, title, emb) VALUES ('{id}', {n}, '{word}', {vector})"),
    )
    .await;
}

async fn rename(server: &TestServer, name: &str, from: &str, to: &str) {
    run(
        server,
        &format!("UPDATE {name} SET id = '{to}' WHERE id = '{from}'"),
    )
    .await;
}

/// Check that the scan, the text search and the vector search of `name` each
/// return exactly `expected`, as `(id, n)` in key order.
async fn assert_holds(server: &TestServer, name: &str, step: &str, expected: &[(&str, usize)]) {
    let listed: Vec<String> = expected.iter().map(|(id, n)| format!("{id}:{n}")).collect();
    assert_eq!(
        rows(server, &format!("SELECT id, n FROM {name} ORDER BY id")).await,
        listed,
        "{name}, {step}: scan"
    );
    for (n, (word, vector)) in (1..).zip(SIGNS) {
        let holder: Vec<String> = expected
            .iter()
            .filter(|(_, held)| *held == n)
            .map(|(id, held)| format!("{id}:{held}"))
            .collect();
        assert_eq!(
            rows(
                server,
                &format!("SELECT id, n FROM {name} WHERE text_match(title, '{word}')")
            )
            .await,
            holder,
            "{name}, {step}: text search for {word}"
        );
        let near = rows(
            server,
            &format!("SELECT id, n FROM {name} ORDER BY vector_distance(emb, {vector}) LIMIT 9"),
        )
        .await;
        if let Some(holder) = holder.first() {
            assert_eq!(
                near.first(),
                Some(holder),
                "{name}, {step}: nearest row to {word}"
            );
        }
        let mut near = near;
        near.sort();
        assert_eq!(near, listed, "{name}, {step}: vector search");
    }
}

async fn restarted(server: TestServer, flush: usize) -> (TestServer, TestDataDir) {
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    TestServer::open_on_path_with_columnar_flush_threshold(dir, flush).await
}

async fn assert_duplicate_key(server: &TestServer, sql: &str) {
    let refused = server.exec(sql).await;
    assert!(
        refused.as_ref().is_err_and(|e| e.contains("23505")),
        "{sql}: {refused:?}"
    );
}

/// Rejects `[]` for the text search for `alpha` and one vector hit for two
/// rows: the new `a` takes the entries of `b`. After the DELETE it rejects a
/// `b` that neither search returns. Mutation: insert under the old surrogate
/// in phase 2 of `apply_columnar_update_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renamed_row_and_a_new_row_at_its_old_key_are_found_apart() {
    for flush in [LARGE_FLUSH, SMALL_FLUSH] {
        let server = TestServer::start_with_columnar_flush_threshold(flush).await;
        for engine in COLUMNAR_FAMILY {
            let name = format!("ckc_reuse_{engine}");
            create(&server, &name, engine).await;
            insert(&server, &name, "a", 1).await;
            insert(&server, &name, "z", 4).await;

            rename(&server, &name, "a", "b").await;
            assert_holds(&server, &name, "renamed", &[("b", 1), ("z", 4)]).await;
            insert(&server, &name, "a", 2).await;
            assert_holds(
                &server,
                &name,
                "old key reused",
                &[("a", 2), ("b", 1), ("z", 4)],
            )
            .await;
            run(&server, &format!("DELETE FROM {name} WHERE id = 'a'")).await;
            assert_holds(&server, &name, "new row deleted", &[("b", 1), ("z", 4)]).await;
        }
    }
}

/// Rejects a node that does not start: two live rows under one surrogate.
/// Mutation: drop `new_surrogate` from the WAL row of a resolved update, and
/// insert a moved row under its old surrogate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_a_renamed_row_and_the_new_row_at_its_old_key() {
    for flush in [LARGE_FLUSH, SMALL_FLUSH] {
        let server = TestServer::start_with_columnar_flush_threshold(flush).await;
        for engine in COLUMNAR_FAMILY {
            let name = format!("ckc_boot_{engine}");
            create(&server, &name, engine).await;
            insert(&server, &name, "a", 1).await;
            rename(&server, &name, "a", "b").await;
            insert(&server, &name, "a", 2).await;

            let block = format!("ckc_boot_block_{engine}");
            create(&server, &block, engine).await;
            insert(&server, &block, "a", 1).await;
            run(&server, "BEGIN").await;
            rename(&server, &block, "a", "b").await;
            insert(&server, &block, "a", 2).await;
            run(&server, "COMMIT").await;
        }

        let (server, _dir) = restarted(server, flush).await;
        for engine in COLUMNAR_FAMILY {
            for name in [
                format!("ckc_boot_{engine}"),
                format!("ckc_boot_block_{engine}"),
            ] {
                assert_holds(&server, &name, "restarted", &[("a", 2), ("b", 1)]).await;
                // The restored binding of the old key serves the next rename.
                rename(&server, &name, "a", "c").await;
                insert(&server, &name, "a", 3).await;
                assert_holds(
                    &server,
                    &name,
                    "renamed after the restart",
                    &[("a", 3), ("b", 1), ("c", 2)],
                )
                .await;
            }
        }
    }
}

/// Rejects a swap that leaves the word of one row on the other's key.
/// Mutation: remove the search entries of the old surrogates after the new
/// entries go in, in phase 3 of `apply_columnar_update_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_that_swap_keys_in_one_statement_keep_their_own_entries() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        for block in [false, true] {
            let name = format!("ckc_swap_{engine}_{block}");
            create(&server, &name, engine).await;
            insert(&server, &name, "a", 1).await;
            insert(&server, &name, "b", 2).await;
            insert(&server, &name, "c", 3).await;
            if block {
                run(&server, "BEGIN").await;
            }
            run(
                &server,
                &format!(
                    "UPDATE {name} SET id = CASE WHEN id = 'a' THEN 'b' ELSE 'a' END WHERE n < 3"
                ),
            )
            .await;
            if block {
                run(&server, "COMMIT").await;
            }
            assert_holds(&server, &name, "swapped", &[("a", 2), ("b", 1), ("c", 3)]).await;
        }
    }
}

/// Rejects one row for two after COMMIT, and a search that misses `b`.
/// Mutation: stage the post-image under the matched surrogate in
/// `stage_columnar_resolved_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_renames_a_row_and_reuses_its_key() {
    for flush in [LARGE_FLUSH, SMALL_FLUSH] {
        let server = TestServer::start_with_columnar_flush_threshold(flush).await;
        for engine in COLUMNAR_FAMILY {
            let name = format!("ckc_block_{engine}");
            create(&server, &name, engine).await;
            insert(&server, &name, "a", 1).await;
            insert(&server, &name, "z", 4).await;
            let scan = format!("SELECT id, n FROM {name} ORDER BY id");

            run(&server, "BEGIN").await;
            rename(&server, &name, "a", "b").await;
            insert(&server, &name, "a", 2).await;
            // The second rename finds the staged row, not the committed one.
            rename(&server, &name, "a", "c").await;
            assert_eq!(rows(&server, &scan).await, ["b:1", "c:2", "z:4"], "{name}");
            run(&server, "COMMIT").await;
            assert_holds(&server, &name, "committed", &[("b", 1), ("c", 2), ("z", 4)]).await;
        }
    }
}

/// Rejects a rename that outlives its rollback in the scan or in a search.
/// Mutation: skip the tombstone of the old slot in
/// `stage_columnar_resolved_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_undoes_a_rename() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_undo_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        insert(&server, &name, "z", 4).await;

        run(&server, "BEGIN").await;
        rename(&server, &name, "a", "b").await;
        insert(&server, &name, "a", 2).await;
        run(&server, "ROLLBACK").await;
        assert_holds(&server, &name, "rolled back", &[("a", 1), ("z", 4)]).await;

        run(&server, "BEGIN").await;
        rename(&server, &name, "z", "y").await;
        run(&server, "SAVEPOINT s").await;
        rename(&server, &name, "a", "b").await;
        insert(&server, &name, "a", 2).await;
        run(&server, "ROLLBACK TO SAVEPOINT s").await;
        run(&server, "COMMIT").await;
        assert_holds(&server, &name, "savepoint", &[("a", 1), ("y", 4)]).await;
    }
}

/// Rejects a block UPDATE that answers 1 and a COMMIT that destroys the
/// committed row `c`. Mutation: drop the `held` test in
/// `stage_columnar_resolved_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_onto_a_live_key_answers_the_duplicate_key_error() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_dup_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "b", 1).await;
        insert(&server, &name, "c", 3).await;
        let onto_c = format!("UPDATE {name} SET id = 'c' WHERE id = 'b'");

        assert_duplicate_key(&server, &onto_c).await;
        run(&server, "BEGIN").await;
        assert_duplicate_key(&server, &onto_c).await;
        run(&server, "ROLLBACK").await;
        // Both rows of one statement on one new key.
        assert_duplicate_key(&server, &format!("UPDATE {name} SET id = 'd'")).await;
        assert_holds(&server, &name, "refused", &[("b", 1), ("c", 3)]).await;
    }
}

/// Rejects a node that does not start after one part of a two-column key
/// changes. Mutation: bind the parts joined by a comma in
/// `new_key_identity`: the next INSERT of the new key then binds a second
/// surrogate for the same key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_composite_key_change_survives_a_restart() {
    let server = TestServer::start().await;
    run(
        &server,
        "CREATE COLLECTION ckc_two (region TEXT PRIMARY KEY, id INT PRIMARY KEY, n INT) \
         WITH (engine = 'columnar')",
    )
    .await;
    run(
        &server,
        "INSERT INTO ckc_two (region, id, n) VALUES ('eu', 1, 1)",
    )
    .await;
    run(&server, "UPDATE ckc_two SET id = 2 WHERE region = 'eu'").await;
    run(
        &server,
        "INSERT INTO ckc_two (region, id, n) VALUES ('eu', 1, 2)",
    )
    .await;
    run(
        &server,
        "UPSERT INTO ckc_two (region, id, n) VALUES ('eu', 2, 3)",
    )
    .await;
    let scan = "SELECT region, id, n FROM ckc_two ORDER BY id";
    assert_eq!(rows(&server, scan).await, ["eu:1:2", "eu:2:3"]);

    let (server, _dir) = restarted(server, LARGE_FLUSH).await;
    assert_eq!(rows(&server, scan).await, ["eu:1:2", "eu:2:3"]);
}

/// Rejects an answer of 1 row and a KV row whose key column names a key it is
/// not stored under. Mutation: drop `check_predicate_keeps_key` from the KV
/// update plan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kv_update_refuses_a_new_primary_key() {
    let server = TestServer::start().await;
    run(
        &server,
        "CREATE COLLECTION ckc_kv (id TEXT PRIMARY KEY, n INT) WITH (engine = 'kv')",
    )
    .await;
    run(&server, "INSERT INTO ckc_kv (id, n) VALUES ('a', 1)").await;
    for sql in [
        "UPDATE ckc_kv SET id = 'b' WHERE id = 'a'",
        "UPDATE ckc_kv SET id = 'b' WHERE n = 1",
    ] {
        let refused = server.exec(sql).await;
        assert!(
            refused.as_ref().is_err_and(|e| e.contains("23000")),
            "{sql}: {refused:?}"
        );
    }
    run(&server, "UPDATE ckc_kv SET id = 'a', n = 2 WHERE id = 'a'").await;
    assert_eq!(rows(&server, "SELECT id, n FROM ckc_kv").await, ["a:2"]);
}

/// Rejects a read before the rename that misses `a` or names `b`, live and
/// after a restart. Mutation: skip the delete of the old key in phase 1 of
/// `apply_columnar_update_rows`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_before_a_rename_sees_the_old_key() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_cut_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
    }
    // Margins on both sides of `before` keep millisecond rounding out.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let before = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_cut_{engine}");
        rename(&server, &name, "a", "b").await;
        insert(&server, &name, "a", 2).await;
    }

    let past = |name: &str| format!("SELECT id, n FROM {name} AS OF SYSTEM TIME {before}");
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_cut_{engine}");
        assert_eq!(rows(&server, &past(&name)).await, ["a:1"], "{name}");
    }
    let (server, _dir) = restarted(server, LARGE_FLUSH).await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("ckc_cut_{engine}");
        assert_eq!(
            rows(&server, &past(&name)).await,
            ["a:1"],
            "{name}, restarted"
        );
        assert_holds(&server, &name, "restarted", &[("a", 2), ("b", 1)]).await;
    }
}
