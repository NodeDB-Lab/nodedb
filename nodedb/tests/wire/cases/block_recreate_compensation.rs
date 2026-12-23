// SPDX-License-Identifier: BUSL-1.1

//! Compiled only with `--features failpoints`.
//!
//! A COMMIT finalizes its DDL and then fails to dispatch its INSERT. Each
//! object the block dropped is back with its old definition, and each object
//! it created is gone.

#![cfg(feature = "failpoints")]

use crate::harness::TestServer;

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// Rows of `show`, each joined into one string.
async fn shown(server: &TestServer, show: &str) -> Vec<String> {
    server
        .query_rows(show)
        .await
        .unwrap_or_else(|e| panic!("{show}: {e}"))
        .into_iter()
        .map(|row| row.join(" "))
        .collect()
}

/// `create` takes the object name and the value that `show` prints.
/// `drop` takes the object name.
async fn check(
    values: [&str; 2],
    show: &str,
    create: impl Fn(&str, &str) -> String,
    drop: impl Fn(&str) -> String,
) {
    let server = TestServer::start_with_failpoints(
        "commit::single_shard_redo_commit=fail(injected dispatch failure)",
    )
    .await;
    let [old, new] = values;
    run(
        &server,
        &[
            "CREATE COLLECTION cmp_docs (id TEXT PRIMARY KEY, owner TEXT, t FLOAT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION cmp_rows (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            &create("cmp_kept", old),
            &create("cmp_gone", old),
        ],
    )
    .await;
    let before = shown(&server, show).await;
    assert_eq!(before.len(), 2, "{before:?}");

    run(
        &server,
        &[
            "BEGIN",
            &drop("cmp_kept"),
            &create("cmp_kept", new),
            &drop("cmp_gone"),
            &create("cmp_made", new),
            "INSERT INTO cmp_rows (id) VALUES ('r1')",
        ],
    )
    .await;
    assert!(
        server.exec("COMMIT").await.is_err(),
        "the injected dispatch error fails the COMMIT"
    );

    let mut after = shown(&server, show).await;
    let mut before = before;
    after.sort();
    before.sort();
    assert_eq!(after, before, "{show}");
}

/// Rejects the second predicate mode, a missing policy, and a created one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_restores_rls_policies() {
    check(
        ["READ", "WRITE"],
        "SHOW RLS POLICIES",
        |name, kind| format!("CREATE RLS POLICY {name} ON cmp_docs FOR {kind} USING (owner = 'a')"),
        |name| format!("DROP RLS POLICY {name} ON cmp_docs"),
    )
    .await;
}

/// Rejects the second mask, a missing policy, and a created one. The policy is
/// keyed by its role, so each name here is a role.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_restores_redaction_policies() {
    check(
        ["one", "two"],
        "SHOW REDACTION POLICIES",
        |role, mask| {
            format!(
                "CREATE REDACTION POLICY p_{role} ON cmp_docs FOR ROLE {role} \
                 (owner MASK '{mask}')"
            )
        },
        |role| format!("DROP REDACTION POLICY ON cmp_docs FOR ROLE {role}"),
    )
    .await;
}

/// Rejects the second cron, a missing schedule, and a created one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_restores_schedules() {
    check(
        ["0 3 1 1 *", "0 4 1 1 *"],
        "SHOW SCHEDULES",
        |name, cron| format!("CREATE SCHEDULE {name} CRON '{cron}' AS BEGIN RETURN 1; END"),
        |name| format!("DROP SCHEDULE {name}"),
    )
    .await;
}

/// Rejects the second threshold, a missing alert, and a created one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_commit_restores_alerts() {
    check(
        ["90", "10"],
        "SHOW ALERTS",
        |name, limit| {
            format!(
                "CREATE ALERT {name} ON cmp_docs CONDITION avg(t) > {limit} WINDOW '5m' \
                 NOTIFY TOPIC 'cmp_topic'"
            )
        },
        |name| format!("DROP ALERT {name}"),
    )
    .await;
}
