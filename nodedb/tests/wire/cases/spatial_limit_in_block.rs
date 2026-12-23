// SPDX-License-Identifier: BUSL-1.1

//! LIMIT, OFFSET and ORDER BY of a spatial read inside a transaction block
//! apply to the rows the block sees: a row the block deleted takes no place,
//! and a row the block inserted counts.

use super::spatial_rows_fixture::{ENGINES, HOME, WITHIN, create, insert, rows, run};
use crate::harness::TestServer;

/// `k0:0` to `k2:2`, each at the point the spatial predicate matches.
async fn seed(server: &TestServer, name: &str) {
    for n in 0..3 {
        insert(server, name, &format!("k{n}"), n).await;
    }
}

/// The rows of a spatial read of `name` with `tail` after its WHERE.
async fn read(server: &TestServer, name: &str, tail: &str) -> Vec<String> {
    rows(
        server,
        &format!("SELECT id, n FROM {name} WHERE {WITHIN} {tail}"),
    )
    .await
}

/// Check that `found` holds `count` distinct rows, every one of `allowed`.
fn assert_some_of(found: &[String], count: usize, allowed: &[&str], context: &str) {
    let mut distinct = found.to_vec();
    distinct.sort();
    distinct.dedup();
    assert_eq!(
        distinct.len(),
        found.len(),
        "{context}: repeats in {found:?}"
    );
    assert_eq!(found.len(), count, "{context}: {found:?}");
    for row in found {
        assert!(allowed.contains(&row.as_str()), "{context}: {found:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_after_a_delete_in_the_block_is_filled_by_the_rows_left() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("slb_delete_{engine}");
        create(&server, &name, engine).await;
        seed(&server, &name).await;
        let left = ["k1:1", "k2:2"];

        run(&server, "BEGIN").await;
        run(&server, &format!("DELETE FROM {name} WHERE id = 'k0'")).await;
        for (tail, count) in [
            ("LIMIT 0", 0),
            ("LIMIT 1", 1),
            ("LIMIT 2", 2),
            ("LIMIT 3", 2),
            ("LIMIT 1 OFFSET 1", 1),
            ("LIMIT 1 OFFSET 2", 0),
        ] {
            let found = read(&server, &name, tail).await;
            assert_some_of(&found, count, &left, &format!("{name} {tail}"));
        }
        assert_eq!(
            read(&server, &name, "ORDER BY n LIMIT 1").await,
            ["k1:1"],
            "{name}"
        );
        run(&server, "ROLLBACK").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_limit_after_an_insert_in_the_block_counts_the_new_row() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("slb_insert_{engine}");
        create(&server, &name, engine).await;
        seed(&server, &name).await;
        let seen = ["k0:0", "k1:1", "k2:2", "k9:9"];

        run(&server, "BEGIN").await;
        insert(&server, &name, "k9", 9).await;
        for (tail, count) in [
            ("LIMIT 0", 0),
            ("LIMIT 1", 1),
            ("LIMIT 3", 3),
            ("LIMIT 4", 4),
            ("LIMIT 9", 4),
            ("LIMIT 2 OFFSET 3", 1),
        ] {
            let found = read(&server, &name, tail).await;
            assert_some_of(&found, count, &seen, &format!("{name} {tail}"));
        }
        assert_eq!(
            read(&server, &name, "ORDER BY n DESC LIMIT 1").await,
            ["k9:9"],
            "{name}"
        );
        run(&server, "ROLLBACK").await;
        assert_eq!(read(&server, &name, "LIMIT 1").await.len(), 1, "{name}");
    }
}

/// The nearest row by distance after the block deleted the nearest stored
/// one, then after it inserted a nearer one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_by_distance_limit_ranks_the_rows_the_block_sees() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("slb_nearest_{engine}");
        create(&server, &name, engine).await;
        for (id, lng) in [("far", "1.003"), ("mid", "1.002"), ("near", "1.001")] {
            run(
                &server,
                &format!("INSERT INTO {name} (id, n, loc) VALUES ('{id}', 1, ST_Point({lng}, 1))"),
            )
            .await;
        }
        let nearest = format!(
            "SELECT id, ST_Distance(loc, {HOME}) AS d FROM {name} WHERE {WITHIN} \
             ORDER BY d LIMIT 1"
        );
        let nearest_id = async || {
            let found = rows(&server, &nearest).await;
            assert_eq!(found.len(), 1, "{name}: {found:?}");
            found[0].split(':').next().unwrap_or_default().to_string()
        };
        assert_eq!(nearest_id().await, "near", "{name}");

        run(&server, "BEGIN").await;
        run(&server, &format!("DELETE FROM {name} WHERE id = 'near'")).await;
        assert_eq!(nearest_id().await, "mid", "{name}");
        insert(&server, &name, "here", 1).await;
        assert_eq!(nearest_id().await, "here", "{name}");
        run(&server, "ROLLBACK").await;
        assert_eq!(nearest_id().await, "near", "{name}");
    }
}
