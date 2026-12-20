// SPDX-License-Identifier: BUSL-1.1

//! Two transactions that create one name, committed one after the other.
//!
//! Each session buffers the same `CREATE` inside `BEGIN`, so both name checks
//! ran before either COMMIT. The first COMMIT must succeed. The second must
//! refuse with a duplicate-object SQLSTATE and leave the first object as it
//! was.

use std::sync::Arc;

use tokio::sync::{Barrier, oneshot};

use crate::control::cluster::test_one_node::boot;
use crate::control::server::shared::session::commit_test_support::commit_buffered_ddl;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};
use crate::control::state::SharedState;

use super::create_race_tests::{CASES, Case, DUPLICATE, run};

/// Buffer `sql` in an open transaction, wait until the other session did the
/// same, then COMMIT once `turn` fires. `done` fires after the COMMIT.
async fn session(
    state: Arc<SharedState>,
    sql: &'static str,
    buffered: Arc<Barrier>,
    turn: Option<oneshot::Receiver<()>>,
    done: Option<oneshot::Sender<()>>,
) -> Result<(), String> {
    conn_scope::scoped(async move {
        ddl_buffer::activate();
        run(&state, sql).await?;
        buffered.wait().await;
        if let Some(turn) = turn {
            let _ = turn.await;
        }
        let committed = commit_buffered_ddl(&state)
            .await
            .map_err(|e| format!("COMMIT: {e}"));
        if let Some(done) = done {
            let _ = done.send(());
        }
        committed
    })
    .await
}

async fn commit_race(case: &Case) -> Result<(), String> {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in case.setup {
        run(&state, statement)
            .await
            .map_err(|e| format!("setup `{statement}` refused: {e}"))?;
    }
    let buffered = Arc::new(Barrier::new(2));
    let (done_tx, done_rx) = oneshot::channel();
    let first = tokio::spawn(session(
        Arc::clone(&state),
        case.sql,
        Arc::clone(&buffered),
        None,
        Some(done_tx),
    ));
    let second = tokio::spawn(session(
        Arc::clone(&state),
        case.sql,
        buffered,
        Some(done_rx),
        None,
    ));
    let (first, second) = (
        first.await.expect("first session task"),
        second.await.expect("second session task"),
    );
    cluster.shutdown().await;
    let is_duplicate =
        |e: &str| DUPLICATE.iter().any(|code| e.contains(code)) || e.contains("already exists");
    match (first, second) {
        (Ok(()), Err(e)) if is_duplicate(&e) => Ok(()),
        (Err(_), Err(e)) if case.winner_may_refuse && is_duplicate(&e) => Ok(()),
        (Ok(()), Ok(())) => Err("both COMMITs succeeded, one was overwritten".to_string()),
        (a, b) => Err(format!("outcomes {a:?} and {b:?}")),
    }
}

/// The second COMMIT of a create that both sessions buffered refuses with a
/// duplicate error. The test names each case that does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_commit_of_one_buffered_create_refuses_with_a_duplicate_error() {
    let mut failed = Vec::new();
    // `CREATE TENANT` refuses inside a transaction at its own statement.
    for case in CASES.iter().filter(|case| case.label != "tenant") {
        if let Err(why) = commit_race(case).await {
            failed.push(format!("{}: {why}", case.label));
        }
    }
    assert!(failed.is_empty(), "racing commits:\n{}", failed.join("\n"));
}

/// Run `statements` in one open transaction, then COMMIT. Returns the first
/// refusal, from a statement or from the COMMIT.
async fn transaction(state: Arc<SharedState>, statements: &[&str]) -> Result<(), String> {
    conn_scope::scoped(async move {
        ddl_buffer::activate();
        for statement in statements {
            run(&state, statement).await?;
        }
        commit_buffered_ddl(&state)
            .await
            .map_err(|e| format!("COMMIT: {e}"))
    })
    .await
}

const ROLE: &str = "CREATE ROLE order_role";
const OTHER_ROLE: &str = "CREATE ROLE order_other";

/// A name that an earlier statement of the same transaction dropped is free
/// again at COMMIT, although the committed catalog still holds it. A create
/// of a name that is live in the transaction refuses at its own statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_released_earlier_in_the_transaction_commits() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in [ROLE, OTHER_ROLE] {
        run(&state, statement).await.expect("setup create");
    }

    let drop_then_create = transaction(Arc::clone(&state), &["DROP ROLE order_role", ROLE]).await;
    let create_drop_create = transaction(
        Arc::clone(&state),
        &[
            "DROP ROLE order_other",
            OTHER_ROLE,
            "DROP ROLE order_other",
            OTHER_ROLE,
        ],
    )
    .await;
    let two_creates = transaction(
        Arc::clone(&state),
        &["CREATE ROLE order_two", "CREATE ROLE order_two"],
    )
    .await;
    cluster.shutdown().await;

    assert_eq!(drop_then_create, Ok(()), "drop then create of one name");
    assert_eq!(create_drop_create, Ok(()), "drop, create, drop, create");
    let refusal = two_creates.expect_err("two creates of one name in a transaction");
    assert!(
        DUPLICATE.iter().any(|code| refusal.contains(code)) || refusal.contains("already exists"),
        "{refusal}"
    );
}
