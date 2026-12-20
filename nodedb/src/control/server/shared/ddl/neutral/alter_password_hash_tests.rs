// SPDX-License-Identifier: BUSL-1.1

//! Two `ALTER USER ... SET PASSWORD` statements that overlap hash their
//! password before the DDL preparation lock and never under it.
//!
//! Both statements read the user, hash, and wait for the lock. The first
//! commits and changes the user, so the second finds a changed base. It
//! carries its password over and does not hash again.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::control::cluster::test_one_node::boot;
use crate::control::metadata_proposer::ddl_prepare::LOCK_REQUESTS;
use crate::control::metadata_proposer::lock_ddl_preparation_async;
use crate::control::security::credential::ARGON2_HASHES;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::session::DetachedTxnScope;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// How long both statements get to reach the lock.
const REQUEST_WAIT: Duration = Duration::from_secs(3);

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "race",
        TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

/// Run `sql` and report its outcome as `Ok` or the SQLSTATE and text of the refusal.
async fn run(state: &SharedState, sql: &str) -> Result<(), String> {
    let scope = DetachedTxnScope::new();
    match ddl::dispatch(state, &superuser(), sql, DatabaseId::DEFAULT, &scope.ctx()).await {
        None => Err("unrecognized".to_string()),
        Some(Ok(_)) => Ok(()),
        Some(Err(DdlError {
            sqlstate, message, ..
        })) => Err(format!("{sqlstate}: {message}")),
    }
}

/// Wait until `requests` reaches `want`, or until [`REQUEST_WAIT`] passes.
async fn wait_for_requests(requests: &AtomicUsize, want: usize) {
    let deadline = Instant::now() + REQUEST_WAIT;
    while requests.load(Ordering::SeqCst) < want && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_changed_user_takes_the_prepared_password_without_a_second_hash() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    run(&state, "CREATE USER pw_user PASSWORD 'Pw-start-aaaa-71x'")
        .await
        .expect("create the user");
    let before = ARGON2_HASHES.load(Ordering::SeqCst);

    let requests = Arc::new(AtomicUsize::new(0));
    let guard = lock_ddl_preparation_async(&state).await;
    let start = |sql: &'static str| {
        let state = Arc::clone(&state);
        let requests = Arc::clone(&requests);
        tokio::spawn(LOCK_REQUESTS.scope(requests, async move { run(&state, sql).await }))
    };
    let first = start("ALTER USER pw_user SET PASSWORD 'Pw-change-one-72x'");
    let second = start("ALTER USER pw_user SET PASSWORD 'Pw-change-two-73x'");
    wait_for_requests(&requests, 2).await;
    drop(guard);
    first.await.expect("first task").expect("first alter");
    second.await.expect("second task").expect("second alter");
    let hashes = ARGON2_HASHES.load(Ordering::SeqCst) - before;
    cluster.shutdown().await;

    assert_eq!(hashes, 2, "one hash per statement, none under the lock");
}
