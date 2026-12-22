// SPDX-License-Identifier: BUSL-1.1

//! A rate-gate window is armed when its counter is created and never moves
//! afterwards. A key hammered past its window restarts with a fresh counter
//! once the window has passed, instead of staying at the old count.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::harness::TestServer;

const CONNECTIONS: usize = 8;
const HAMMER: Duration = Duration::from_secs(5);
const CHECK: &str = "SELECT RATE_CHECK('g', 'hot', 1000000, 1)";
const REMAINING: &str = "SELECT RATE_REMAINING('g', 'hot', 1000000, 1)";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hammered_key_restarts_after_its_window() {
    let server = TestServer::start().await;
    let calls = Arc::new(AtomicU64::new(0));

    let mut workers = Vec::new();
    for _ in 0..CONNECTIONS {
        let (client, handle) = server
            .connect_as("nodedb", "nodedb")
            .await
            .expect("extra connection");
        let calls = Arc::clone(&calls);
        workers.push(tokio::spawn(async move {
            let deadline = Instant::now() + HAMMER;
            while Instant::now() < deadline {
                if client.simple_query(CHECK).await.is_ok() {
                    calls.fetch_add(1, Ordering::Relaxed);
                }
            }
            handle.abort();
        }));
    }
    for worker in workers {
        worker.await.expect("RATE_CHECK worker panicked");
    }
    let calls = calls.load(Ordering::Relaxed);
    // The floor only shows that the key was hammered within its window. It
    // stays low so a loaded test host still passes.
    assert!(calls > 100, "the hammer made only {calls} calls");

    tokio::time::sleep(Duration::from_secs(3)).await;

    let rows = server
        .query_text(REMAINING)
        .await
        .unwrap_or_else(|e| panic!("{REMAINING}: {e}"));
    let remaining: serde_json::Value =
        serde_json::from_str(&rows[0]).unwrap_or_else(|e| panic!("{REMAINING} returns JSON: {e}"));
    let current = remaining["current"]
        .as_i64()
        .expect("current is an integer");
    let resets_in_ms = remaining["resets_in_ms"]
        .as_i64()
        .expect("resets_in_ms is an integer");
    assert!(
        current == 0 || (current < calls as i64 && (1..=1000).contains(&resets_in_ms)),
        "the counter must have restarted after {calls} calls: {remaining}"
    );
}
