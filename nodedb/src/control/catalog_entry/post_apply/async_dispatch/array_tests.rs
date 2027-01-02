use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
use crate::bridge::envelope::{Payload, Response, Status};
use crate::types::Lsn;
use crate::wal::WalManager;

const CORES: usize = 2;

fn fixture() -> (
    Arc<SharedState>,
    Vec<CoreChannelDataSide>,
    tempfile::TempDir,
) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("array.wal")).expect("test WAL"),
    );
    let (dispatcher, sides) = Dispatcher::new(CORES, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    (state, sides, directory)
}

fn step(plan: &PhysicalPlan) -> &'static str {
    match plan {
        PhysicalPlan::Array(ArrayOp::DropArray { .. }) => "drop",
        PhysicalPlan::Array(ArrayOp::PurgeArrayDrop { .. }) => "purge",
        PhysicalPlan::Array(ArrayOp::RekeyArray { .. }) => "rekey",
        PhysicalPlan::Array(ArrayOp::OpenArray { .. }) => "open",
        _ => "other",
    }
}

/// Run `work` while answering every core request with the status
/// `status_of` gives its step. Returns the work's result and the steps
/// each core saw, in order.
async fn run_answering<T: Send + 'static>(
    state: &Arc<SharedState>,
    sides: &mut [CoreChannelDataSide],
    work: impl std::future::Future<Output = T> + Send + 'static,
    status_of: impl Fn(&'static str) -> Status,
) -> (T, Vec<Vec<&'static str>>) {
    let task = tokio::spawn(work);
    let mut seen = vec![Vec::new(); sides.len()];
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !task.is_finished() && std::time::Instant::now() < deadline {
        for (core_id, side) in sides.iter_mut().enumerate() {
            if let Ok(request) = side.request_rx.try_pop() {
                let kind = step(&request.inner.plan);
                seen[core_id].push(kind);
                side.response_tx
                    .try_push(BridgeResponse {
                        inner: Response {
                            request_id: request.inner.request_id,
                            status: status_of(kind),
                            attempt: 1,
                            partial: false,
                            payload: Payload::empty(),
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        },
                    })
                    .expect("fake data-plane response queue has capacity");
            }
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
    let result = task.await.expect("post-apply task");
    (result, seen)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drop_stages_then_purges_on_every_core() {
    let (state, mut sides, _directory) = fixture();
    let shared = Arc::clone(&state);
    let (result, seen) = run_answering(
        &state,
        &mut sides,
        async move { drop_on_every_core(&shared, 1, 1, "grid").await },
        |_| Status::Ok,
    )
    .await;
    result.expect("the drop completes");
    assert!(seen.iter().all(|steps| steps == &["drop", "purge"]));
}

/// The catalog row is gone before the stage, so a refused stage returns
/// `Err`: the re-delivered entry stages again.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_stage_fails_the_post_apply() {
    let (state, mut sides, _directory) = fixture();
    let shared = Arc::clone(&state);
    let (result, seen) = run_answering(
        &state,
        &mut sides,
        async move { drop_on_every_core(&shared, 1, 1, "grid").await },
        |kind| {
            if kind == "drop" {
                Status::Error
            } else {
                Status::Ok
            }
        },
    )
    .await;
    assert!(result.is_err(), "a refused stage must fail the post-apply");
    assert!(seen.iter().all(|steps| steps == &["drop"]));
}

/// A failed purge leaves the tombstone to the next open of the identity.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_purge_counts_as_done() {
    let (state, mut sides, _directory) = fixture();
    let shared = Arc::clone(&state);
    let (result, _) = run_answering(
        &state,
        &mut sides,
        async move { drop_on_every_core(&shared, 1, 1, "grid").await },
        |kind| {
            if kind == "purge" {
                Status::Error
            } else {
                Status::Ok
            }
        },
    )
    .await;
    result.expect("the tombstone owns a failed purge");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_rekey_fails_the_post_apply() {
    let (state, mut sides, _directory) = fixture();
    let shared = Arc::clone(&state);
    let (result, seen) = run_answering(
        &state,
        &mut sides,
        async move { rekey_on_every_core(&shared, 1, 1, "grid", 2).await },
        |_| Status::Error,
    )
    .await;
    assert!(result.is_err(), "a refused rekey must fail the post-apply");
    assert!(seen.iter().all(|steps| steps == &["rekey"]));
}
