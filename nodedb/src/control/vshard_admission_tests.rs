use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::{Barrier, Notify};

use super::*;

fn test_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(30)
}

fn shard(id: u32) -> VShardId {
    VShardId::new(id)
}

#[tokio::test]
async fn same_vshard_is_serial_and_starts_in_fifo_order() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(4));
    let started = Arc::new(Mutex::new(Vec::new()));
    let release_first = Arc::new(Notify::new());
    let first_started = Arc::new(Notify::new());

    let first = {
        let sequencer = Arc::clone(&sequencer);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release_first);
        let entered = Arc::clone(&first_started);
        tokio::spawn(async move {
            sequencer
                .run(shard(7), move || async move {
                    started.lock().await.push(1);
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
                .await
        })
    };
    first_started.notified().await;

    let second = {
        let sequencer = Arc::clone(&sequencer);
        let started = Arc::clone(&started);
        tokio::spawn(async move {
            sequencer
                .run(shard(7), move || async move {
                    started.lock().await.push(2);
                    Ok(())
                })
                .await
        })
    };
    while sequencer.slots[7].capacity.available_permits() != 2 {
        tokio::task::yield_now().await;
    }
    let third = {
        let sequencer = Arc::clone(&sequencer);
        let started = Arc::clone(&started);
        tokio::spawn(async move {
            sequencer
                .run(shard(7), move || async move {
                    started.lock().await.push(3);
                    Ok(())
                })
                .await
        })
    };
    while sequencer.slots[7].capacity.available_permits() != 1 {
        tokio::task::yield_now().await;
    }
    release_first.notify_one();
    first
        .await
        .expect("first task joins")
        .expect("first succeeds");
    second
        .await
        .expect("second task joins")
        .expect("second succeeds");
    third
        .await
        .expect("third task joins")
        .expect("third succeeds");
    assert_eq!(*started.lock().await, vec![1, 2, 3]);
}

#[tokio::test]
async fn different_vshards_overlap() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(2));
    let barrier = Arc::new(Barrier::new(2));
    let first = {
        let sequencer = Arc::clone(&sequencer);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            sequencer
                .run(shard(1), move || async move {
                    barrier.wait().await;
                    Ok(())
                })
                .await
        })
    };
    let second = {
        let sequencer = Arc::clone(&sequencer);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            sequencer
                .run(shard(2), move || async move {
                    barrier.wait().await;
                    Ok(())
                })
                .await
        })
    };
    first.await.expect("first joins").expect("first succeeds");
    second
        .await
        .expect("second joins")
        .expect("second succeeds");
}

#[tokio::test]
async fn overflow_is_typed_and_immediate() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(1));
    let release = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let held = {
        let sequencer = Arc::clone(&sequencer);
        let release = Arc::clone(&release);
        let entered = Arc::clone(&entered);
        tokio::spawn(async move {
            sequencer
                .run(shard(3), move || async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
                .await
        })
    };
    entered.notified().await;
    let result = sequencer.run(shard(3), || async { Ok(()) }).await;
    assert!(matches!(
        result,
        Err(crate::Error::VShardAdmissionCapacityExceeded {
            vshard_id,
            capacity: 1
        }) if vshard_id == shard(3)
    ));
    release.notify_one();
    held.await
        .expect("held task joins")
        .expect("held task succeeds");
}

#[tokio::test]
async fn abort_and_error_release_the_admission_slot() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(1));
    let entered = Arc::new(Notify::new());
    let blocked = {
        let sequencer = Arc::clone(&sequencer);
        let entered = Arc::clone(&entered);
        tokio::spawn(async move {
            sequencer
                .run(shard(4), move || async move {
                    entered.notify_one();
                    std::future::pending::<crate::Result<()>>().await
                })
                .await
        })
    };
    entered.notified().await;
    blocked.abort();
    let _ = blocked.await;
    sequencer
        .run(shard(4), || async { Ok(()) })
        .await
        .expect("abort releases slot");

    let error = sequencer
        .run(shard(4), || async {
            Err::<(), _>(crate::Error::Internal {
                detail: "expected test error".into(),
            })
        })
        .await;
    assert!(matches!(error, Err(crate::Error::Internal { .. })));
    sequencer
        .run(shard(4), || async { Ok(()) })
        .await
        .expect("error releases slot");
}

#[tokio::test]
async fn panic_releases_the_admission_slot() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(1));
    let panicking = {
        let sequencer = Arc::clone(&sequencer);
        tokio::spawn(async move {
            sequencer
                .run::<(), _, _>(shard(4), || async {
                    panic!("expected admission callback panic")
                })
                .await
        })
    };
    assert!(panicking.await.expect_err("task must panic").is_panic());
    sequencer
        .run(shard(4), || async { Ok(()) })
        .await
        .expect("panic releases the admission slot");
}

#[tokio::test]
async fn wrapped_callback_serializes_the_unchanged_raw_proposer() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(2));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    let entered = Arc::new(Notify::new());
    let raw: Arc<AsyncRaftProposer> = {
        let active = Arc::clone(&active);
        let maximum = Arc::clone(&maximum);
        let release = Arc::clone(&release);
        let entered = Arc::clone(&entered);
        Arc::new(move |_vshard, _key, data, _deadline| {
            let active = Arc::clone(&active);
            let maximum = Arc::clone(&maximum);
            let release = Arc::clone(&release);
            let entered = Arc::clone(&entered);
            Box::pin(async move {
                let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                maximum.fetch_max(now, Ordering::SeqCst);
                entered.notify_one();
                release.notified().await;
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(crate::control::wal_replication::AppliedOutput::new(data))
            })
        })
    };
    let wrapped = wrap_async_raft_proposer(Arc::clone(&sequencer), applying_submit(raw));
    let first = {
        let wrapped = Arc::clone(&wrapped);
        tokio::spawn(async move { wrapped(5, 11, vec![1], test_deadline()).await })
    };
    entered.notified().await;
    let second = {
        let wrapped = Arc::clone(&wrapped);
        tokio::spawn(async move { wrapped(5, 12, vec![2], test_deadline()).await })
    };
    while sequencer.slots[5].capacity.available_permits() != 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(maximum.load(Ordering::SeqCst), 1);
    release.notify_one();
    assert_eq!(
        first
            .await
            .expect("first joins")
            .expect("first success")
            .payload,
        vec![1]
    );
    entered.notified().await;
    release.notify_one();
    assert_eq!(
        second
            .await
            .expect("second joins")
            .expect("second success")
            .payload,
        vec![2]
    );
    assert_eq!(maximum.load(Ordering::SeqCst), 1);
}

/// Records the key of every proposal that reaches the raw proposer.
fn recording_proposer() -> (Arc<AsyncRaftProposer>, Arc<std::sync::Mutex<Vec<u64>>>) {
    let proposed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let raw: Arc<AsyncRaftProposer> = {
        let proposed = Arc::clone(&proposed);
        Arc::new(move |_vshard, key, data, _deadline| {
            let proposed = Arc::clone(&proposed);
            Box::pin(async move {
                proposed.lock().expect("proposed log").push(key);
                Ok(crate::control::wal_replication::AppliedOutput::new(data))
            })
        })
    };
    (raw, proposed)
}

/// Wait until `taken` places of `vshard`'s queue are held.
async fn until_queued(sequencer: &VShardAdmissionSequencer, vshard: usize, taken: usize) {
    while sequencer.capacity - sequencer.slots[vshard].capacity.available_permits() != taken {
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_queued_proposal_past_its_deadline_leaves_the_queue_and_never_proposes() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(8));
    let (raw, proposed) = recording_proposer();
    let wrapped = wrap_async_raft_proposer(Arc::clone(&sequencer), applying_submit(raw));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let holder = {
        let sequencer = Arc::clone(&sequencer);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        tokio::spawn(async move {
            sequencer
                .run(shard(6), move || async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(())
                })
                .await
        })
    };
    entered.notified().await;

    let start = tokio::time::Instant::now();
    let expiring = tokio::spawn(wrapped(
        6,
        21,
        vec![21],
        start + std::time::Duration::from_secs(1),
    ));
    until_queued(&sequencer, 6, 2).await;
    let second = tokio::spawn(wrapped(
        6,
        22,
        vec![22],
        start + std::time::Duration::from_secs(60),
    ));
    until_queued(&sequencer, 6, 3).await;
    let third = tokio::spawn(wrapped(
        6,
        23,
        vec![23],
        start + std::time::Duration::from_secs(60),
    ));
    until_queued(&sequencer, 6, 4).await;

    let expired = expiring.await.expect("expiring joins");
    assert!(
        matches!(expired, Err(crate::Error::DeadlineExceeded { .. })),
        "a proposal still queued at its deadline fails with the deadline error, got {expired:?}"
    );
    assert!(
        proposed.lock().expect("proposed log").is_empty(),
        "a proposal that left the queue never reaches the raw proposer"
    );
    until_queued(&sequencer, 6, 3).await;

    release.notify_one();
    holder
        .await
        .expect("holder joins")
        .expect("holder succeeds");
    assert_eq!(
        second
            .await
            .expect("second joins")
            .expect("second proposes")
            .payload,
        vec![22]
    );
    assert_eq!(
        third
            .await
            .expect("third joins")
            .expect("third proposes")
            .payload,
        vec![23]
    );
    assert_eq!(
        *proposed.lock().expect("proposed log"),
        vec![22, 23],
        "the waiters behind the expired proposal propose in their queue order"
    );
}

/// A two-phase submit: records each proposal as it lands at
/// `(group 1, index = key)`, and applies it only once `release` grants it
/// a permit.
fn two_phase_submit(
    proposed: Arc<std::sync::Mutex<Vec<u64>>>,
    release: Arc<Semaphore>,
) -> Arc<AsyncRaftSubmit> {
    Arc::new(move |_vshard, key, data, _deadline| {
        let proposed = Arc::clone(&proposed);
        let release = Arc::clone(&release);
        Box::pin(async move {
            proposed.lock().expect("proposed log").push(key);
            Ok(ProposedWrite {
                at: Some(ProposedAt {
                    group_id: 1,
                    log_index: key,
                }),
                applied: Box::pin(async move {
                    release
                        .acquire()
                        .await
                        .map_err(|e| crate::Error::Internal {
                            detail: format!("test apply gate closed: {e}"),
                        })?
                        .forget();
                    Ok(crate::control::wal_replication::AppliedOutput::new(data))
                }),
            })
        })
    })
}

/// Two writes of one vShard are in flight at once: the second proposes
/// while the first waits for its apply. The slot records where the last
/// one landed.
#[tokio::test]
async fn two_writes_of_one_vshard_wait_for_their_applies_at_once() {
    let sequencer = Arc::new(VShardAdmissionSequencer::with_capacity(4));
    let proposed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let release = Arc::new(Semaphore::new(0));
    let wrapped = wrap_async_raft_proposer(
        Arc::clone(&sequencer),
        two_phase_submit(Arc::clone(&proposed), Arc::clone(&release)),
    );
    let first = tokio::spawn(wrapped(5, 11, vec![1], test_deadline()));
    let second = tokio::spawn(wrapped(5, 12, vec![2], test_deadline()));
    while proposed.lock().expect("proposed log").len() != 2 {
        tokio::task::yield_now().await;
    }
    assert!(!first.is_finished() && !second.is_finished());
    assert_eq!(
        sequencer.slots[5].capacity.available_permits(),
        2,
        "each write in flight keeps its queue place until its apply"
    );
    let last = sequencer
        .run_after_proposed(shard(5), |last| async move { Ok(last) })
        .await
        .expect("the slot is free while both writes wait for their applies");
    let order = proposed.lock().expect("proposed log").clone();
    assert_eq!(
        last,
        order.last().map(|&key| ProposedAt {
            group_id: 1,
            log_index: key,
        })
    );

    release.add_permits(2);
    let mut results = vec![
        first
            .await
            .expect("first joins")
            .expect("first applies")
            .payload,
        second
            .await
            .expect("second joins")
            .expect("second applies")
            .payload,
    ];
    results.sort();
    assert_eq!(results, vec![vec![1], vec![2]]);
    assert_eq!(sequencer.slots[5].capacity.available_permits(), 4);
}

/// An admission that reads local state waits for this node's apply
/// through the last write the slot recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admission_waits_for_the_last_admitted_apply() {
    let directory = tempfile::tempdir().expect("temporary WAL directory");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&directory.path().join("admission.wal"))
            .expect("test WAL"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");

    let at = ProposedAt {
        group_id: 9,
        log_index: 3,
    };
    let waiter = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            await_admitted_applies(
                &state,
                shard(2),
                Some(at),
                std::time::Instant::now() + std::time::Duration::from_secs(30),
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!waiter.is_finished(), "the entry is not applied here yet");
    state.applied_index_watcher(9).bump(3);
    waiter
        .await
        .expect("waiter joins")
        .expect("the admission proceeds once the entry applied");
}
