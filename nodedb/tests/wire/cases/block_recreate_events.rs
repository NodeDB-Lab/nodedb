// SPDX-License-Identifier: BUSL-1.1

//! Schedules, alerts, topics, change streams and consumer groups inside a
//! block: a CREATE and a DROP see what earlier statements of the block did.

use crate::harness::TestServer;

/// One object kind, with two definitions of one name.
struct Kind {
    first: &'static str,
    second: &'static str,
    drop: &'static str,
    show: &'static str,
    /// Column of `show` that tells the two definitions apart.
    column: usize,
    first_value: &'static str,
    second_value: &'static str,
}

const KINDS: &[Kind] = &[
    Kind {
        first: "CREATE SCHEDULE rec_x CRON '0 3 * * *' AS BEGIN RETURN 1; END",
        second: "CREATE SCHEDULE rec_x CRON '0 4 * * *' AS BEGIN RETURN 1; END",
        drop: "DROP SCHEDULE rec_x",
        show: "SHOW SCHEDULES",
        column: 1,
        first_value: "0 3 * * *",
        second_value: "0 4 * * *",
    },
    Kind {
        first: "CREATE ALERT rec_x ON rec_a CONDITION avg(t) > 90 WINDOW '5m' \
                NOTIFY TOPIC 'rec_topic'",
        second: "CREATE ALERT rec_x ON rec_a CONDITION avg(t) > 10 WINDOW '5m' \
                 NOTIFY TOPIC 'rec_topic'",
        drop: "DROP ALERT rec_x",
        show: "SHOW ALERTS",
        column: 2,
        first_value: "avg(t) > 90",
        second_value: "avg(t) > 10",
    },
    Kind {
        first: "CREATE TOPIC rec_x WITH (RETENTION = '1 hour')",
        second: "CREATE TOPIC rec_x WITH (RETENTION = '2 hours')",
        drop: "DROP TOPIC rec_x",
        show: "SHOW TOPICS",
        column: 1,
        first_value: "3600",
        second_value: "7200",
    },
    Kind {
        first: "CREATE CHANGE STREAM rec_x ON rec_a",
        second: "CREATE CHANGE STREAM rec_x ON rec_b",
        drop: "DROP CHANGE STREAM rec_x",
        show: "SHOW CHANGE STREAMS",
        column: 1,
        first_value: "rec_a",
        second_value: "rec_b",
    },
    // A group holds nothing its statement sets, so both definitions are equal.
    Kind {
        first: "CREATE CONSUMER GROUP rec_x ON rec_stream",
        second: "CREATE CONSUMER GROUP rec_x ON rec_stream",
        drop: "DROP CONSUMER GROUP rec_x ON rec_stream",
        show: "SHOW CONSUMER GROUPS ON rec_stream",
        column: 1,
        first_value: "rec_stream",
        second_value: "rec_stream",
    },
];

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// A server with the collections and the stream the definitions name.
async fn start() -> TestServer {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION rec_a",
            "CREATE COLLECTION rec_b",
            "CREATE COLLECTION rec_c",
            "CREATE CHANGE STREAM rec_stream ON rec_c",
        ],
    )
    .await;
    server
}

/// The distinguishing value of every live row named `rec_x`.
async fn live(server: &TestServer, kind: &Kind) -> Vec<String> {
    server
        .query_rows(kind.show)
        .await
        .unwrap_or_else(|e| panic!("{}: {e}", kind.show))
        .into_iter()
        .filter(|row| row[0] == "rec_x")
        .map(|row| row[kind.column].clone())
        .collect()
}

/// Rejects a refused CREATE, the first definition, and a new definition that
/// is gone after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_object_dropped_and_created_in_a_block_is_new() {
    let server = start().await;
    for kind in KINDS {
        run(
            &server,
            &[kind.first, "BEGIN", kind.drop, kind.second, "COMMIT"],
        )
        .await;
        assert_eq!(
            live(&server, kind).await,
            [kind.second_value],
            "{}",
            kind.show
        );
    }

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;
    for kind in KINDS {
        assert_eq!(
            live(&server, kind).await,
            [kind.second_value],
            "{} after a restart",
            kind.show
        );
    }
}

/// Rejects a second CREATE that succeeds and overwrites the first at COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_create_of_an_event_object_in_a_block_is_refused() {
    let server = start().await;
    for kind in KINDS {
        run(&server, &["BEGIN", kind.first]).await;
        server.expect_error(kind.second, "42710").await;
        run(&server, &["ROLLBACK"]).await;
        assert!(live(&server, kind).await.is_empty(), "{}", kind.show);
    }
}

/// Rejects a DROP that does not find the object the block created, and one
/// that leaves it behind at COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_object_created_and_dropped_in_a_block_is_absent() {
    let server = start().await;
    for kind in KINDS {
        run(&server, &["BEGIN", kind.first, kind.drop, "COMMIT"]).await;
        assert!(live(&server, kind).await.is_empty(), "{}", kind.show);
        // The name is free.
        run(&server, &[kind.first]).await;
        assert_eq!(
            live(&server, kind).await,
            [kind.first_value],
            "{}",
            kind.show
        );
    }
}

/// Rejects a second DROP that finds the row the block already dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_drop_of_an_event_object_in_a_block_is_refused() {
    let server = start().await;
    for kind in KINDS {
        run(&server, &[kind.first, "BEGIN", kind.drop]).await;
        server.expect_error(kind.drop, "42704").await;
        run(&server, &["ROLLBACK"]).await;
        assert_eq!(
            live(&server, kind).await,
            [kind.first_value],
            "{}",
            kind.show
        );
    }
}

/// Rejects the second definition, and no definition, after a ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_keeps_the_event_object_the_block_dropped() {
    let server = start().await;
    for kind in KINDS {
        run(
            &server,
            &[kind.first, "BEGIN", kind.drop, kind.second, "ROLLBACK"],
        )
        .await;
        assert_eq!(
            live(&server, kind).await,
            [kind.first_value],
            "{}",
            kind.show
        );
    }
}

/// `IF EXISTS` finds what the block created. Rejects a drop that answers
/// success and leaves the object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drop_if_exists_finds_what_the_block_created() {
    let server = start().await;
    for (create, drop, show) in [
        (
            "CREATE CHANGE STREAM ife_x ON rec_a",
            "DROP CHANGE STREAM IF EXISTS ife_x",
            "SHOW CHANGE STREAMS",
        ),
        (
            "CREATE CONSUMER GROUP ife_x ON rec_stream",
            "DROP CONSUMER GROUP ife_x ON rec_stream IF EXISTS",
            "SHOW CONSUMER GROUPS ON rec_stream",
        ),
    ] {
        run(&server, &["BEGIN", create, drop, "COMMIT"]).await;
        let rows = server
            .query_rows(show)
            .await
            .unwrap_or_else(|e| panic!("{show}: {e}"));
        assert!(
            !rows.iter().any(|row| row[0] == "ife_x"),
            "{show}: {rows:?}"
        );
    }
}
