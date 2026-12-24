// SPDX-License-Identifier: BUSL-1.1

//! A spatial index keeps the first SRID its column held until the collection
//! or the column is dropped. Deleting every row, `TRUNCATE`, a history purge,
//! a restart and a `RESTORE` keep it. A rolled-back first write leaves none.

use std::time::Duration;

use super::backup_support::{drain_backup, push_restore};
use super::spatial_rows_fixture::{ENGINES, HOME, OTHER_SRID, create, insert, run};
use crate::harness::TestServer;

const TENANT: u64 = 1;

/// Longer than the history window of `start_with_fast_version_cleanup`, so a
/// pass removes every ended R-tree entry.
const PURGE_WAIT: Duration = Duration::from_secs(30);

/// The two ways a collection loses every row.
const EMPTYINGS: [&str; 2] = ["delete", "truncate"];

/// An `INSERT` of row `id` at a point in another SRID than `insert` writes.
fn other_srid_insert(name: &str, id: &str) -> String {
    format!("INSERT INTO {name} (id, n, loc) VALUES ('{id}', 9, {OTHER_SRID})")
}

/// Create one collection per engine and emptying, each holding the SRID
/// `insert` writes and no row. Returns their names.
async fn emptied_collections(server: &TestServer, prefix: &str) -> Vec<String> {
    let mut names = Vec::new();
    for engine in ENGINES {
        for emptying in EMPTYINGS {
            let name = format!("{prefix}_{engine}_{emptying}");
            create(server, &name, engine).await;
            insert(server, &name, "a", 1).await;
            let sql = if emptying == "delete" {
                format!("DELETE FROM {name} WHERE id = 'a'")
            } else {
                format!("TRUNCATE {name}")
            };
            run(server, &sql).await;
            names.push(name);
        }
    }
    names
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_emptied_index_keeps_its_srid_after_a_purge_and_a_restart() {
    let server = TestServer::start_with_fast_version_cleanup().await;
    let names = emptied_collections(&server, "held_purge").await;
    tokio::time::sleep(PURGE_WAIT).await;
    for name in &names {
        server
            .expect_error(&other_srid_insert(name, "b"), "22000")
            .await;
    }

    // A graceful shutdown writes the final checkpoints.
    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    for name in &names {
        server
            .expect_error(&other_srid_insert(name, "c"), "22000")
            .await;
        insert(&server, name, "d", 4).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_keeps_the_srid_of_an_emptied_index() {
    let source = TestServer::start().await;
    let names = emptied_collections(&source, "held_restore").await;
    let backup = drain_backup(&source.client, TENANT).await.expect("backup");
    drop(source);

    let target = TestServer::start().await;
    push_restore(&target.client, TENANT, backup)
        .await
        .expect("restore");
    for name in &names {
        target
            .expect_error(&other_srid_insert(name, "b"), "22000")
            .await;
        insert(&target, name, "c", 3).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rolled_back_first_write_leaves_no_srid() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let block = format!("held_rollback_{engine}");
        create(&server, &block, engine).await;
        run(&server, "BEGIN").await;
        run(&server, &other_srid_insert(&block, "a")).await;
        run(&server, "ROLLBACK").await;
        insert(&server, &block, "b", 2).await;

        let savepoint = format!("held_savepoint_{engine}");
        create(&server, &savepoint, engine).await;
        run(&server, "BEGIN").await;
        run(&server, "SAVEPOINT s").await;
        run(&server, &other_srid_insert(&savepoint, "a")).await;
        run(&server, "ROLLBACK TO SAVEPOINT s").await;
        insert(&server, &savepoint, "b", 2).await;
        run(&server, "COMMIT").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_collection_frees_its_srid() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("held_drop_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        run(&server, &format!("DROP COLLECTION {name}")).await;
        create(&server, &name, engine).await;
        run(&server, &other_srid_insert(&name, "a")).await;
    }
}

/// Only a strict collection has `DROP COLUMN` among the spatial engines.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_column_frees_its_srid() {
    let server = TestServer::start().await;
    let name = "held_drop_column";
    run(
        &server,
        &format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, n INT, loc GEOMETRY) \
             WITH (engine='document_strict')"
        ),
    )
    .await;
    insert(&server, name, "a", 1).await;
    run(&server, &format!("DELETE FROM {name} WHERE id = 'a'")).await;
    run(&server, &format!("ALTER COLLECTION {name} DROP COLUMN loc")).await;
    run(
        &server,
        &format!("ALTER COLLECTION {name} ADD COLUMN loc GEOMETRY"),
    )
    .await;
    run(&server, &other_srid_insert(name, "b")).await;
}

/// A dropped column releases its SRID. The column that takes its name holds
/// the SRID of its own first row, and replay after a restart keeps that one.
/// A replay that re-applies the dropped column's rows refuses the new SRID
/// or fails boot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_column_added_after_a_drop_keeps_its_own_srid_over_a_restart() {
    let server = TestServer::start().await;
    // Only a strict document collection takes `DROP COLUMN`.
    let engines = ["document_strict"];
    for engine in engines {
        let name = format!("readded_{engine}");
        create(&server, &name, engine).await;
        insert(&server, &name, "a", 1).await;
        run(&server, &format!("ALTER COLLECTION {name} DROP COLUMN loc")).await;
        run(
            &server,
            &format!("ALTER COLLECTION {name} ADD COLUMN loc GEOMETRY SPATIAL_INDEX"),
        )
        .await;
        run(&server, &other_srid_insert(&name, "b")).await;
    }

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    for engine in engines {
        let name = format!("readded_{engine}");
        run(&server, &other_srid_insert(&name, "c")).await;
        server
            .expect_error(
                &format!("INSERT INTO {name} (id, n, loc) VALUES ('d', 4, {HOME})"),
                "22000",
            )
            .await;
    }
}
