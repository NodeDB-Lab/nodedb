use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::*;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

#[tokio::test]
async fn a_request_with_no_probe_in_flight_runs_one() {
    let coalescer = ReadIndexCoalescer::new();
    let probes = AtomicU64::new(0);
    let index = coalescer
        .read_index(deadline(), || async {
            Ok(probes.fetch_add(1, Ordering::SeqCst) + 10)
        })
        .await;
    assert_eq!(index, Ok(10));
    assert_eq!(probes.load(Ordering::SeqCst), 1);
}

/// A request that arrives while a probe runs never takes that probe's
/// answer: it waits for a probe that started after it.
#[tokio::test]
async fn a_request_arriving_during_a_probe_waits_for_the_next_one() {
    let coalescer = Arc::new(ReadIndexCoalescer::new());
    let release = Arc::new(Notify::new());
    let probes = Arc::new(AtomicU64::new(0));

    let first = {
        let coalescer = Arc::clone(&coalescer);
        let release = Arc::clone(&release);
        let probes = Arc::clone(&probes);
        tokio::spawn(async move {
            coalescer
                .read_index(deadline(), || {
                    let release = Arc::clone(&release);
                    let probes = Arc::clone(&probes);
                    async move {
                        let n = probes.fetch_add(1, Ordering::SeqCst) + 1;
                        if n == 1 {
                            release.notified().await;
                        }
                        Ok(n * 100)
                    }
                })
                .await
        })
    };
    while probes.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }

    let second = {
        let coalescer = Arc::clone(&coalescer);
        let probes = Arc::clone(&probes);
        tokio::spawn(async move {
            coalescer
                .read_index(deadline(), || {
                    let probes = Arc::clone(&probes);
                    async move { Ok((probes.fetch_add(1, Ordering::SeqCst) + 1) * 100) }
                })
                .await
        })
    };
    tokio::task::yield_now().await;
    release.notify_one();

    assert_eq!(first.await.expect("first"), Ok(100));
    assert_eq!(second.await.expect("second"), Ok(200));
    assert_eq!(probes.load(Ordering::SeqCst), 2);
}

/// A runner dropped mid-probe leaves no probe marked in flight.
#[tokio::test]
async fn a_cancelled_runner_does_not_block_later_requests() {
    let coalescer = Arc::new(ReadIndexCoalescer::new());
    let stuck = {
        let coalescer = Arc::clone(&coalescer);
        tokio::spawn(async move { coalescer.read_index(deadline(), std::future::pending).await })
    };
    tokio::task::yield_now().await;
    stuck.abort();
    let _ = stuck.await;

    let index = coalescer.read_index(deadline(), || async { Ok(7) }).await;
    assert_eq!(index, Ok(7));
}

#[tokio::test]
async fn a_request_past_its_deadline_times_out() {
    let coalescer = Arc::new(ReadIndexCoalescer::new());
    let holder = {
        let coalescer = Arc::clone(&coalescer);
        tokio::spawn(async move { coalescer.read_index(deadline(), std::future::pending).await })
    };
    tokio::task::yield_now().await;
    let refused = coalescer
        .read_index(Instant::now() + Duration::from_millis(20), || async {
            Ok(1)
        })
        .await;
    assert!(matches!(refused, Err(ReadIndexRefusal::Timeout { .. })));
    holder.abort();
}
