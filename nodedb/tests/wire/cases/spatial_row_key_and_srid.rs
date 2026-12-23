// SPDX-License-Identifier: BUSL-1.1

//! Spatial index membership and the one-SRID rule.
//!
//! Every stored row is one R-tree entry, whatever its primary key's type or
//! name. A field's index holds one SRID, and the statement that brings another
//! one fails, inside a transaction block as outside one.

use super::spatial_rows_fixture::{
    COLUMNAR_FAMILY, ENGINES, HOME, OTHER_SRID, create, insert, matched, matched_columns, run,
};
use crate::harness::TestServer;

/// A single-column key shape: its column definition, column name and values.
struct Key {
    tag: &'static str,
    definition: &'static str,
    column: &'static str,
    values: [&'static str; 3],
}

const KEYS: [Key; 4] = [
    Key {
        tag: "text",
        definition: "id TEXT PRIMARY KEY",
        column: "id",
        values: ["'a'", "'deadbeef'", "'c'"],
    },
    Key {
        tag: "int",
        definition: "id INT PRIMARY KEY",
        column: "id",
        values: ["1", "2", "3"],
    },
    Key {
        tag: "bigint",
        definition: "id BIGINT PRIMARY KEY",
        column: "id",
        values: ["5000000001", "5000000002", "5000000003"],
    },
    Key {
        tag: "uuid",
        definition: "id UUID PRIMARY KEY",
        column: "id",
        values: [
            "'00000000-0000-0000-0000-000000000001'",
            "'00000000-0000-0000-0000-000000000002'",
            "'00000000-0000-0000-0000-000000000003'",
        ],
    },
];

async fn seed(server: &TestServer, name: &str) {
    insert(server, name, "a", 1).await;
    insert(server, name, "deadbeef", 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_row_is_indexed_and_one_srid_holds_for_each_key_type() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        for key in KEYS {
            let name = format!("srk_{engine}_{}", key.tag);
            let (column, [first, second, third]) = (key.column, key.values);
            run(
                &server,
                &format!(
                    "CREATE COLLECTION {name} ({}, n INT, loc GEOMETRY SPATIAL_INDEX) \
                     WITH (engine='{engine}')",
                    key.definition
                ),
            )
            .await;
            for (value, n) in [(first, 1), (second, 2)] {
                run(
                    &server,
                    &format!("INSERT INTO {name} ({column}, n, loc) VALUES ({value}, {n}, {HOME})"),
                )
                .await;
            }
            let stored = [first, second]
                .iter()
                .zip([1, 2])
                .map(|(value, n)| format!("{}:{n}", value.trim_matches('\'')))
                .collect::<Vec<String>>();
            let columns = format!("{column}, n");
            assert_eq!(
                matched_columns(&server, &name, &columns).await,
                stored,
                "{name}"
            );

            server
                .expect_error(
                    &format!(
                        "INSERT INTO {name} ({column}, n, loc) VALUES ({third}, 3, {OTHER_SRID})"
                    ),
                    "22000",
                )
                .await;
            server
                .expect_error(
                    &format!("UPDATE {name} SET loc = {OTHER_SRID} WHERE {column} = {first}"),
                    "22000",
                )
                .await;
            assert_eq!(
                matched_columns(&server, &name, &columns).await,
                stored,
                "{name}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_named_pk_beside_a_nullable_id_column_indexes_every_row() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("srk_pk_{engine}");
        run(
            &server,
            &format!(
                "CREATE COLLECTION {name} (pk TEXT PRIMARY KEY, id TEXT, n INT, \
                 loc GEOMETRY SPATIAL_INDEX) WITH (engine='{engine}')"
            ),
        )
        .await;
        for (pk, id, n) in [
            ("p1", "'x'", 1),
            ("p2", "NULL", 2),
            ("p3", "'x'", 3),
            ("p4", "''", 4),
        ] {
            run(
                &server,
                &format!("INSERT INTO {name} (pk, id, n, loc) VALUES ('{pk}', {id}, {n}, {HOME})"),
            )
            .await;
        }
        assert_eq!(
            matched_columns(&server, &name, "pk, n").await,
            ["p1:1", "p2:2", "p3:3", "p4:4"],
            "{name}"
        );
        server
            .expect_error(
                &format!("INSERT INTO {name} (pk, n, loc) VALUES ('p5', 5, {OTHER_SRID})"),
                "22000",
            )
            .await;
        server
            .expect_error(
                &format!("UPDATE {name} SET loc = {OTHER_SRID} WHERE pk = 'p2'"),
                "22000",
            )
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_under_a_composite_key_are_each_indexed() {
    let server = TestServer::start().await;
    for engine in COLUMNAR_FAMILY {
        let name = format!("srk_composite_{engine}");
        run(
            &server,
            &format!(
                "CREATE COLLECTION {name} (region TEXT PRIMARY KEY, k INT PRIMARY KEY, n INT, \
                 loc GEOMETRY SPATIAL_INDEX) WITH (engine='{engine}')"
            ),
        )
        .await;
        run(
            &server,
            &format!(
                "INSERT INTO {name} (region, k, n, loc) \
                 VALUES ('eu', 1, 1, {HOME}), ('eu', 2, 2, {HOME}), ('us', 1, 3, {HOME})"
            ),
        )
        .await;
        assert_eq!(
            matched_columns(&server, &name, "region, k, n").await,
            ["eu:1:1", "eu:2:2", "us:1:3"],
            "{name}"
        );
        server
            .expect_error(
                &format!(
                    "INSERT INTO {name} (region, k, n, loc) VALUES ('us', 2, 4, {OTHER_SRID})"
                ),
                "22000",
            )
            .await;
        server
            .expect_error(
                &format!("UPDATE {name} SET loc = {OTHER_SRID} WHERE region = 'eu' AND k = 1"),
                "22000",
            )
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_statement_bringing_a_second_srid_fails() {
    let server = TestServer::start().await;
    for engine in ENGINES {
        let name = format!("srk_block_{engine}");
        create(&server, &name, engine).await;
        seed(&server, &name).await;
        for sql in [
            format!("INSERT INTO {name} (id, n, loc) VALUES ('c', 3, {OTHER_SRID})"),
            format!("UPDATE {name} SET loc = {OTHER_SRID} WHERE id = 'a'"),
        ] {
            run(&server, "BEGIN").await;
            server.expect_error(&sql, "22000").await;
            run(&server, "ROLLBACK").await;
        }
        assert_eq!(
            matched(&server, &name).await,
            ["a:1", "deadbeef:2"],
            "{name}"
        );

        // An index holding no row takes its SRID from the block's first one.
        let fresh = format!("srk_fresh_{engine}");
        create(&server, &fresh, engine).await;
        run(&server, "BEGIN").await;
        run(
            &server,
            &format!("INSERT INTO {fresh} (id, n, loc) VALUES ('a', 1, {HOME})"),
        )
        .await;
        run(
            &server,
            &format!("INSERT INTO {fresh} (id, n) VALUES ('b', 2)"),
        )
        .await;
        server
            .expect_error(
                &format!("INSERT INTO {fresh} (id, n, loc) VALUES ('c', 3, {OTHER_SRID})"),
                "22000",
            )
            .await;
        run(&server, "ROLLBACK").await;
    }
}
