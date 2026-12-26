//! Unit tests for the coordinator-owned OLLP dependent-read retry loop.
//!
//! These drive the REAL `CalvinCompletionRegistry` via a fake "scheduler" task,
//! without a live server/executor. The coordinator's injected `submit` closure
//! returns a `RoutedAssignment` carrying a deterministic `(epoch, position)` —
//! exactly the `(epoch, position)` the loop feeds to
//! `register_completion_report(TxnId::new(epoch, position))`. The closure also forwards
//! that same `TxnId` to the fake over an mpsc channel; the fake stores a
//! verdict, `Abort(PredictionDrift)` for the first K submissions and
//! `Commit` after, then calls `note_completion_ack(txn, 1)` (1 participant →
//! fires the outcome). The `rescan` closure increments a counter and returns a
//! fresh prediction vec.
//!
//! The routed `submit` returns the assignment itself (the leader
//! assigns and replies with `(epoch, position)`), so the loop never calls
//! `register_submission` and the fake needs no `note_assigned`. The
//! `(epoch, position)` source is deterministic on the test side: `epoch =
//! inbox_seq`, `position = 0`. Both the `RoutedAssignment` returned by `submit`
//! AND the fake's `note_verdict` / `note_completion_ack` use that same
//! `TxnId`, so they always match.
//!
//! Determinism: a current-thread runtime plus a bounded fake channel with enough
//! capacity that the closure's `send().await` never yields control to the fake
//! before `register_completion_report` runs.

use super::*;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crate::control::cluster::calvin::executor::ollp::config::OllpConfig;
use nodedb_cluster::calvin::VerdictOutcome;
use nodedb_cluster::calvin::sequencer::error::SequencerError;

/// A deadline no test reaches.
fn far_deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + std::time::Duration::from_secs(5)
}

/// Build an orchestrator with zero backoff so the retry loop runs instantly.
fn zero_backoff_orchestrator() -> OllpOrchestrator {
    OllpOrchestrator::new(OllpConfig {
        backoff_initial: std::time::Duration::ZERO,
        backoff_max: std::time::Duration::ZERO,
        ..OllpConfig::default()
    })
}

/// Spawn the fake scheduler. It reads `TxnId` events (the same `TxnId` the loop
/// registers for completion). For the first `drift_count` events it stores an
/// `Abort(PredictionDrift)` verdict, and a `Commit` verdict after. Each event
/// then acks with a single participant, which fires the outcome. The loop
/// never calls `register_submission`, so `note_assigned` is not needed.
fn spawn_fake_scheduler(
    registry: Arc<CalvinCompletionRegistry>,
    mut rx: tokio::sync::mpsc::Receiver<TxnId>,
    drift_count: u32,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen: u32 = 0;
        while let Some(txn) = rx.recv().await {
            let verdict = if seen < drift_count {
                VerdictOutcome::Abort(AbortReason::PredictionDrift.into())
            } else {
                VerdictOutcome::Commit
            };
            registry.note_verdict(txn, verdict);
            // 1 participant so a single ack completes the attempt.
            registry.note_completion_ack(txn, 1);
            seen += 1;
        }
    })
}

/// Build the deterministic `RoutedAssignment` for a given inbox seq: `epoch =
/// inbox_seq`, `position = 0`, 1 participant. The matching `TxnId` is
/// `TxnId::new(inbox_seq, 0)`.
fn fake_assignment(inbox_seq: u64) -> RoutedAssignment {
    RoutedAssignment {
        inbox_seq,
        epoch: inbox_seq,
        position: 0,
        participants: 1,
    }
}

#[test]
fn converges_after_two_drift_aborts() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();

        let (tx, rx) = tokio::sync::mpsc::channel::<TxnId>(16);
        let fake = spawn_fake_scheduler(Arc::clone(&registry), rx, 2);

        let seq = Arc::new(AtomicU64::new(1));
        let submit_calls = Arc::new(AtomicU64::new(0));
        let rescan_calls = Arc::new(AtomicU32::new(0));

        let result = {
            let seq = Arc::clone(&seq);
            let submit_calls = Arc::clone(&submit_calls);
            let rescan_calls = Arc::clone(&rescan_calls);
            let tx = tx.clone();
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 5,
                initial_predicted: vec![1, 2, 3],
                submit: move |_predicted: &Vec<u32>| {
                    let seq = Arc::clone(&seq);
                    let submit_calls = Arc::clone(&submit_calls);
                    let tx = tx.clone();
                    async move {
                        submit_calls.fetch_add(1, Ordering::SeqCst);
                        let inbox_seq = seq.fetch_add(1, Ordering::SeqCst);
                        let assignment = fake_assignment(inbox_seq);
                        let txn = TxnId::new(assignment.epoch, assignment.position);
                        tx.send(txn).await.expect("fake recv alive");
                        Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                    }
                },
                rescan: move || {
                    let rescan_calls = Arc::clone(&rescan_calls);
                    async move {
                        let n = rescan_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(vec![100 + n])
                    }
                },
            })
            .await
        };

        assert!(
            matches!(result, Ok(DependentOutcome::Committed { .. })),
            "expected Committed, got {result:?}"
        );
        assert_eq!(
            submit_calls.load(Ordering::SeqCst),
            3,
            "two drift aborts + one success → three submits"
        );
        assert_eq!(
            rescan_calls.load(Ordering::SeqCst),
            2,
            "fresh re-scan runs once per drift abort"
        );
        drop(tx);
        let _ = fake.await;
    });
}

#[test]
fn exhausts_on_persistent_drift() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();

        // Drift on every attempt (large count → never commits).
        let (tx, rx) = tokio::sync::mpsc::channel::<TxnId>(16);
        let fake = spawn_fake_scheduler(Arc::clone(&registry), rx, u32::MAX);

        let seq = Arc::new(AtomicU64::new(1));
        let submit_calls = Arc::new(AtomicU64::new(0));

        let result = {
            let seq = Arc::clone(&seq);
            let submit_calls = Arc::clone(&submit_calls);
            let tx = tx.clone();
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 3,
                initial_predicted: vec![1],
                submit: move |_predicted: &Vec<u32>| {
                    let seq = Arc::clone(&seq);
                    let submit_calls = Arc::clone(&submit_calls);
                    let tx = tx.clone();
                    async move {
                        submit_calls.fetch_add(1, Ordering::SeqCst);
                        let inbox_seq = seq.fetch_add(1, Ordering::SeqCst);
                        let assignment = fake_assignment(inbox_seq);
                        let txn = TxnId::new(assignment.epoch, assignment.position);
                        tx.send(txn).await.expect("fake recv alive");
                        Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                    }
                },
                rescan: move || async move { Ok(vec![1]) },
            })
            .await
        };

        assert!(
            matches!(
                result,
                Err(Error::OllpExhausted {
                    retries: 3,
                    cause: OllpExhaustedCause::PredicateDrift
                })
            ),
            "expected drift exhaustion after 3 retries, got {result:?}"
        );
        assert_eq!(
            submit_calls.load(Ordering::SeqCst),
            4,
            "max_retries (3) + 1 → four submits before exhaustion"
        );
        drop(tx);
        let _ = fake.await;
    });
}

#[test]
fn pre_admission_retry_does_not_rescan() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();

        // No drift path needed: the first two submits fail pre-admission, the
        // third admits and the fake immediately commits it.
        let (tx, rx) = tokio::sync::mpsc::channel::<TxnId>(16);
        let fake = spawn_fake_scheduler(Arc::clone(&registry), rx, 0);

        let seq = Arc::new(AtomicU64::new(1));
        let submit_calls = Arc::new(AtomicU64::new(0));
        let rescan_calls = Arc::new(AtomicU32::new(0));

        let result = {
            let seq = Arc::clone(&seq);
            let submit_calls = Arc::clone(&submit_calls);
            let rescan_calls = Arc::clone(&rescan_calls);
            let tx = tx.clone();
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 5,
                initial_predicted: vec![1],
                submit: move |_predicted: &Vec<u32>| {
                    let seq = Arc::clone(&seq);
                    let submit_calls = Arc::clone(&submit_calls);
                    let tx = tx.clone();
                    async move {
                        let n = submit_calls.fetch_add(1, Ordering::SeqCst);
                        if n < 2 {
                            // PRE-ADMISSION failure: nothing executes, no re-scan.
                            return Err(OllpError::Sequencer(SequencerError::Unavailable));
                        }
                        let inbox_seq = seq.fetch_add(1, Ordering::SeqCst);
                        let assignment = fake_assignment(inbox_seq);
                        let txn = TxnId::new(assignment.epoch, assignment.position);
                        tx.send(txn).await.expect("fake recv alive");
                        Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                    }
                },
                rescan: move || {
                    let rescan_calls = Arc::clone(&rescan_calls);
                    async move {
                        rescan_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(vec![1])
                    }
                },
            })
            .await
        };

        assert!(
            matches!(result, Ok(DependentOutcome::Committed { .. })),
            "expected Committed, got {result:?}"
        );
        assert_eq!(
            submit_calls.load(Ordering::SeqCst),
            3,
            "two pre-admission failures + one success → three submits"
        );
        assert_eq!(
            rescan_calls.load(Ordering::SeqCst),
            0,
            "pre-admission failure resubmits the SAME prediction — no re-scan"
        );
        drop(tx);
        let _ = fake.await;
    });
}

#[test]
fn empty_write_set_short_circuits_without_submitting() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();
        let rescan_calls = Arc::new(AtomicU32::new(0));

        let result = {
            let rescan_calls = Arc::clone(&rescan_calls);
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 5,
                initial_predicted: Vec::<u32>::new(),
                // A zero-match prediction builds no TxClass, so nothing is
                // submitted and nothing is awaited.
                submit: move |_predicted: &Vec<u32>| async move {
                    Ok::<Option<RoutedAssignment>, OllpError>(None)
                },
                rescan: move || {
                    let rescan_calls = Arc::clone(&rescan_calls);
                    async move {
                        rescan_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(vec![1])
                    }
                },
            })
            .await
        };

        assert!(
            matches!(result, Ok(DependentOutcome::NoOp)),
            "expected NoOp, got {result:?}"
        );
        assert_eq!(
            rescan_calls.load(Ordering::SeqCst),
            0,
            "an empty write set is decided, not drifting — no re-scan"
        );
    });
}

#[test]
fn terminal_pre_admission_error_is_surfaced_not_retried() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();
        let submit_calls = Arc::new(AtomicU64::new(0));

        let result = {
            let submit_calls = Arc::clone(&submit_calls);
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 5,
                initial_predicted: vec![1],
                submit: move |_predicted: &Vec<u32>| {
                    let submit_calls = Arc::clone(&submit_calls);
                    async move {
                        submit_calls.fetch_add(1, Ordering::SeqCst);
                        Err::<Option<RoutedAssignment>, OllpError>(OllpError::Terminal(Box::new(
                            Error::BadRequest {
                                detail: "Calvin transaction spans multiple databases".to_owned(),
                            },
                        )))
                    }
                },
                rescan: move || async move { Ok(vec![1]) },
            })
            .await
        };

        assert!(
            matches!(result, Err(Error::BadRequest { .. })),
            "expected the underlying error, got {result:?}"
        );
        assert_eq!(
            submit_calls.load(Ordering::SeqCst),
            1,
            "a deterministic pre-admission failure is not retried"
        );
    });
}

#[test]
fn exhausted_pre_admission_reports_its_cause_not_drift() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();

        let result = run_dependent_with_retry(DependentRetryArgs {
            registry: &registry,
            orchestrator: &orchestrator,
            predicate_class_hash: 0xABCD,
            tenant_id: TenantId::new(1),
            deadline: far_deadline(),
            ollp_max_retries: 2,
            initial_predicted: vec![1],
            // Retryable every time: the loop exhausts, and the carried cause
            // must reach the exhaustion error instead of a drift claim.
            submit: move |_predicted: &Vec<u32>| async move {
                Err::<Option<RoutedAssignment>, OllpError>(OllpError::Retryable(Box::new(
                    Error::NoLeader {
                        vshard_id: crate::types::VShardId::new(0),
                    },
                )))
            },
            rescan: move || async move { Ok(vec![1]) },
        })
        .await;

        let Err(Error::OllpExhausted { retries, cause }) = result else {
            panic!("expected OllpExhausted, got {result:?}");
        };
        assert_eq!(retries, 2);
        assert!(
            matches!(cause, OllpExhaustedCause::PreAdmission(_)),
            "pre-admission exhaustion must not be reported as drift"
        );
        assert!(
            !cause.to_string().contains("matching set"),
            "message must name the real cause: {cause}"
        );
    });
}

/// Run the loop against a fake that answers the first attempt with an
/// ABORT verdict for `reason` and commits every later attempt. Returns
/// the result, the submit count and the rescan count.
fn run_with_first_abort(reason: AbortReason) -> (crate::Result<DependentOutcome>, u64, u32) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");
    rt.block_on(async {
        let registry = CalvinCompletionRegistry::new_detached();
        let orchestrator = zero_backoff_orchestrator();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<TxnId>(16);
        let fake = {
            let registry = Arc::clone(&registry);
            tokio::spawn(async move {
                let mut first = true;
                while let Some(txn) = rx.recv().await {
                    let verdict = if first {
                        VerdictOutcome::Abort(reason.into())
                    } else {
                        VerdictOutcome::Commit
                    };
                    first = false;
                    registry.note_verdict(txn, verdict);
                    registry.note_completion_ack(txn, 1);
                }
            })
        };
        let seq = Arc::new(AtomicU64::new(1));
        let submit_calls = Arc::new(AtomicU64::new(0));
        let rescan_calls = Arc::new(AtomicU32::new(0));
        let result = {
            let seq = Arc::clone(&seq);
            let submit_calls = Arc::clone(&submit_calls);
            let rescan_calls = Arc::clone(&rescan_calls);
            let tx = tx.clone();
            run_dependent_with_retry(DependentRetryArgs {
                registry: &registry,
                orchestrator: &orchestrator,
                predicate_class_hash: 0xABCD,
                tenant_id: TenantId::new(1),
                deadline: far_deadline(),
                ollp_max_retries: 5,
                initial_predicted: vec![1],
                submit: move |_predicted: &Vec<u32>| {
                    let seq = Arc::clone(&seq);
                    let submit_calls = Arc::clone(&submit_calls);
                    let tx = tx.clone();
                    async move {
                        submit_calls.fetch_add(1, Ordering::SeqCst);
                        let assignment = fake_assignment(seq.fetch_add(1, Ordering::SeqCst));
                        let txn = TxnId::new(assignment.epoch, assignment.position);
                        tx.send(txn).await.expect("fake recv alive");
                        Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                    }
                },
                rescan: move || {
                    let rescan_calls = Arc::clone(&rescan_calls);
                    async move {
                        rescan_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(vec![2])
                    }
                },
            })
            .await
        };
        drop(tx);
        let _ = fake.await;
        (
            result,
            submit_calls.load(Ordering::SeqCst),
            rescan_calls.load(Ordering::SeqCst),
        )
    })
}

#[test]
fn a_prediction_drift_abort_rescans_and_retries() {
    let (result, submits, rescans) = run_with_first_abort(AbortReason::PredictionDrift);
    assert!(
        matches!(result, Ok(DependentOutcome::Committed { .. })),
        "expected Committed, got {result:?}"
    );
    assert_eq!(submits, 2, "one drift abort + one commit → two submits");
    assert_eq!(rescans, 1, "the drift abort reads again once");
}

#[test]
fn a_plan_rejected_abort_is_terminal() {
    let (result, submits, rescans) = run_with_first_abort(AbortReason::PlanRejected);
    assert!(
        matches!(result, Err(Error::Internal { .. })),
        "expected an internal error, got {result:?}"
    );
    assert_eq!(submits, 1);
    assert_eq!(rescans, 0);
}

#[test]
fn a_participant_error_abort_is_terminal() {
    let (result, submits, rescans) = run_with_first_abort(AbortReason::ParticipantError);
    assert!(
        matches!(result, Err(Error::CalvinParticipantError)),
        "expected CalvinParticipantError, got {result:?}"
    );
    assert_eq!(submits, 1);
    assert_eq!(rescans, 0);
}

/// A submit whose assignment the fake never completes. The completion
/// wait ends at the statement's deadline as an unknown outcome.
#[tokio::test(start_paused = true)]
async fn the_completion_wait_ends_at_the_statement_deadline() {
    let registry = CalvinCompletionRegistry::new_detached();
    let orchestrator = zero_backoff_orchestrator();
    let start = tokio::time::Instant::now();
    let deadline = start + std::time::Duration::from_millis(100);
    let submit_calls = Arc::new(AtomicU64::new(0));

    let result = {
        let submit_calls = Arc::clone(&submit_calls);
        run_dependent_with_retry(DependentRetryArgs {
            registry: &registry,
            orchestrator: &orchestrator,
            predicate_class_hash: 0xABCD,
            tenant_id: TenantId::new(1),
            deadline,
            ollp_max_retries: 5,
            initial_predicted: vec![1],
            submit: move |_predicted: &Vec<u32>| {
                let submit_calls = Arc::clone(&submit_calls);
                async move {
                    let n = submit_calls.fetch_add(1, Ordering::SeqCst);
                    Ok::<Option<RoutedAssignment>, OllpError>(Some(fake_assignment(n + 1)))
                }
            },
            rescan: move || async move { Ok(vec![1]) },
        })
        .await
    };

    assert!(
        matches!(result, Err(Error::DeadlineExceeded { .. })),
        "expected an unknown outcome, got {result:?}"
    );
    let waited = start.elapsed();
    assert!(
        waited >= std::time::Duration::from_millis(100)
            && waited < std::time::Duration::from_millis(200),
        "the wait ends at the statement deadline, not later: {waited:?}"
    );
    assert_eq!(
        submit_calls.load(Ordering::SeqCst),
        1,
        "an unknown outcome is never resubmitted"
    );
}

/// A drift abort whose re-read ends past the deadline. The next attempt
/// is refused before its submit: nothing of it was submitted.
#[tokio::test(start_paused = true)]
async fn a_retry_after_the_deadline_is_refused_before_submit() {
    let registry = CalvinCompletionRegistry::new_detached();
    let orchestrator = zero_backoff_orchestrator();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(100);

    let (tx, rx) = tokio::sync::mpsc::channel::<TxnId>(16);
    let fake = spawn_fake_scheduler(Arc::clone(&registry), rx, u32::MAX);
    let seq = Arc::new(AtomicU64::new(1));
    let submit_calls = Arc::new(AtomicU64::new(0));

    let result = {
        let seq = Arc::clone(&seq);
        let submit_calls = Arc::clone(&submit_calls);
        let tx = tx.clone();
        run_dependent_with_retry(DependentRetryArgs {
            registry: &registry,
            orchestrator: &orchestrator,
            predicate_class_hash: 0xABCD,
            tenant_id: TenantId::new(1),
            deadline,
            ollp_max_retries: 5,
            initial_predicted: vec![1],
            submit: move |_predicted: &Vec<u32>| {
                let seq = Arc::clone(&seq);
                let submit_calls = Arc::clone(&submit_calls);
                let tx = tx.clone();
                async move {
                    submit_calls.fetch_add(1, Ordering::SeqCst);
                    let assignment = fake_assignment(seq.fetch_add(1, Ordering::SeqCst));
                    let txn = TxnId::new(assignment.epoch, assignment.position);
                    tx.send(txn).await.expect("fake recv alive");
                    Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                }
            },
            rescan: move || async move {
                tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                Ok(vec![2])
            },
        })
        .await
    };

    let Err(Error::DataPlane(code)) = &result else {
        panic!("expected a definite refusal, got {result:?}");
    };
    assert_eq!(
        code,
        &crate::bridge::envelope::ErrorCode::ExpiredBeforeExecution
    );
    assert_eq!(
        submit_calls.load(Ordering::SeqCst),
        1,
        "the attempt after the deadline is never submitted"
    );
    drop(tx);
    let _ = fake.await;
}

#[tokio::test]
async fn tenant_budget_exceeded_aborts_retry_loop_with_admission_refused() {
    let registry = CalvinCompletionRegistry::new_detached();
    let orchestrator = OllpOrchestrator::new(OllpConfig {
        tenant_budget_per_minute: 1,
        backoff_initial: std::time::Duration::ZERO,
        backoff_max: std::time::Duration::ZERO,
        ..OllpConfig::default()
    });
    let (tx, rx) = tokio::sync::mpsc::channel::<TxnId>(16);
    let fake = spawn_fake_scheduler(Arc::clone(&registry), rx, u32::MAX);
    let seq = Arc::new(AtomicU64::new(1));

    let result = {
        let seq = Arc::clone(&seq);
        let tx = tx.clone();
        run_dependent_with_retry(DependentRetryArgs {
            registry: &registry,
            orchestrator: &orchestrator,
            predicate_class_hash: 0xABCD,
            tenant_id: TenantId::new(7),
            deadline: far_deadline(),
            ollp_max_retries: 5,
            initial_predicted: vec![1],
            submit: move |_predicted: &Vec<u32>| {
                let seq = Arc::clone(&seq);
                let tx = tx.clone();
                async move {
                    let assignment = fake_assignment(seq.fetch_add(1, Ordering::SeqCst));
                    let txn = TxnId::new(assignment.epoch, assignment.position);
                    tx.send(txn).await.expect("fake recv alive");
                    Ok::<Option<RoutedAssignment>, OllpError>(Some(assignment))
                }
            },
            rescan: move || async move { Ok(vec![1]) },
        })
        .await
    };

    assert!(
        matches!(
            result,
            Err(Error::OllpExhausted {
                retries: 1,
                cause: OllpExhaustedCause::AdmissionRefused { ref detail },
            }) if detail.contains("tenant 7")
        ),
        "expected AdmissionRefused for tenant 7 after one spent retry, got {result:?}"
    );
    drop(tx);
    let _ = fake.await;
}
