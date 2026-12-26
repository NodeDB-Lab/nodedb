// SPDX-License-Identifier: BUSL-1.1

//! Coordinator-owned OLLP dependent-read retry loop.
//!
//! The retry loop for dependent-read (OLLP) Calvin transactions is owned by the
//! coordinator (the pgwire handler), not the per-vshard scheduler. On a
//! `PredictionDrift` abort verdict the loop runs a FRESH pre-execution
//! reconnaissance before resubmitting — a stale prediction can never converge
//! under predicate drift. A participant that finds drift votes abort, drops
//! its slice at the verdict, and acks, which wakes this loop.

use nodedb_cluster::calvin::{AbortReason, AttemptOutcome, CalvinCompletionRegistry, TxnId};
use nodedb_types::TenantId;

use crate::control::cluster::calvin::executor::ollp::error::OllpError;
use crate::control::cluster::calvin::executor::ollp::orchestrator::OllpOrchestrator;
use crate::control::planner::calvin::abort_error::{calvin_abort_error, record_refused_sequences};
use crate::control::planner::calvin::retry_budget::OllpRetryBudget;
use crate::control::planner::calvin::submit::RoutedAssignment;
use crate::control::planner::calvin::submit::budget::budget_ms_until;
use crate::control::planner::calvin::submit::wait::await_completion;
use crate::{Error, OllpExhaustedCause};

// ── run_dependent_with_retry ──────────────────────────────────────────────────

/// Classify a pre-admission `OllpError` for the exhaustion error. A carried
/// `crate::Error` travels verbatim; the orchestrator's own admission verdicts
/// have no inner error and are reported as a refused gate.
fn pre_admission_cause(err: OllpError) -> OllpExhaustedCause {
    match err {
        OllpError::Terminal(cause) | OllpError::Retryable(cause) => {
            OllpExhaustedCause::PreAdmission(cause)
        }
        refused => OllpExhaustedCause::AdmissionRefused {
            detail: refused.to_string(),
        },
    }
}

/// Terminal outcome of the dependent-read retry loop.
#[derive(Debug)]
pub enum DependentOutcome {
    /// The dependent transaction committed. The caller drains the applied
    /// response the scheduler deposited under `txn_id`, and reads each
    /// participant's report from `ack_results`.
    Committed {
        txn_id: TxnId,
        ack_results: Vec<Vec<u8>>,
    },
    /// The batch decided an empty write set — the predicate matched no rows and
    /// no other task in it writes — so no Calvin entry was proposed. The
    /// statement's result is zero rows affected.
    NoOp,
}

/// Coordinator-owned OLLP dependent-read retry loop with FRESH reconnaissance
/// per attempt.
///
/// This is the single owner of the submit → await-assignment → await-completion
/// → (drift ? re-scan : done) loop for dependent-read Calvin transactions.
/// On a `PredictionDrift` abort verdict (every participant dropped the attempt
/// and released its locks before it acked), the loop runs the
/// injected `rescan` closure to produce a FRESH prediction and resubmits — a
/// stale prediction can never converge under predicate drift. On a PRE-ADMISSION
/// failure (`OllpError` from the circuit-breaker / sequencer / tenant budget),
/// nothing executed, so the loop resubmits the SAME prediction after backoff.
///
/// `submit` and `rescan` are injected so this loop is unit-testable WITHOUT a
/// live server/executor: a fake scheduler driving the real
/// [`CalvinCompletionRegistry`] suffices.
///
/// Every attempt shares the statement's `deadline`. A spent deadline before a
/// submit refuses it, since nothing of that attempt was submitted. A
/// completion wait that reaches the deadline is an unknown outcome, and so is
/// a submit that answers [`Error::DeadlineExceeded`]: neither is resubmitted.
pub struct DependentRetryArgs<'a, P, SF, RF> {
    pub registry: &'a CalvinCompletionRegistry,
    pub orchestrator: &'a OllpOrchestrator,
    pub predicate_class_hash: u64,
    pub tenant_id: TenantId,
    pub deadline: tokio::time::Instant,
    pub ollp_max_retries: u32,
    pub initial_predicted: P,
    pub submit: SF,
    pub rescan: RF,
}

pub async fn run_dependent_with_retry<P, SF, SFut, RF, RFut>(
    args: DependentRetryArgs<'_, P, SF, RF>,
) -> crate::Result<DependentOutcome>
where
    SF: FnMut(&P) -> SFut,
    SFut: std::future::Future<Output = Result<Option<RoutedAssignment>, OllpError>>,
    RF: FnMut() -> RFut,
    RFut: std::future::Future<Output = crate::Result<P>>,
{
    let DependentRetryArgs {
        registry,
        orchestrator,
        predicate_class_hash,
        tenant_id,
        deadline,
        ollp_max_retries,
        initial_predicted,
        mut submit,
        mut rescan,
    } = args;
    let mut predicted = initial_predicted;
    let mut budget = OllpRetryBudget::new(
        orchestrator,
        predicate_class_hash,
        tenant_id,
        ollp_max_retries,
    );
    loop {
        budget_ms_until(deadline)?;
        let assignment = match submit(&predicted).await {
            Ok(Some(assignment)) => assignment,
            // Nothing to write: the prediction decided an empty write set, so
            // no transaction was submitted and there is nothing to await.
            Ok(None) => return Ok(DependentOutcome::NoOp),
            // Deterministic pre-admission failure (TxClass construction,
            // authorization, edge-task synthesis). The same inputs reproduce
            // it, so surface the real error instead of retrying and reporting
            // predicate drift that never happened.
            Err(OllpError::Terminal(error)) => return Err(*error),
            // The submit can have been sequenced. A resubmit can apply it twice.
            Err(OllpError::Retryable(error))
                if matches!(*error, Error::DeadlineExceeded { .. }) =>
            {
                return Err(*error);
            }
            Err(ollp_err) => {
                // PRE-ADMISSION failure (routed submit / circuit / budget).
                // Nothing executed, so there is no aborted attempt to re-scan
                // around — resubmit the SAME prediction after backoff.
                if budget.exhausted() {
                    return Err(Error::OllpExhausted {
                        retries: budget.max_retries(),
                        cause: pre_admission_cause(ollp_err),
                    });
                }
                if let Err(budget_err) = budget.spend().await {
                    return Err(Error::OllpExhausted {
                        retries: budget.spent(),
                        cause: pre_admission_cause(budget_err),
                    });
                }
                continue;
            }
        };

        // The assignment (`epoch`/`position`) is produced by
        // `submit_calvin_routed_assign` inside the injected `submit` closure —
        // which routes to the sequencer-group leader and awaits only the
        // assignment phase. The coordinator then awaits completion on its local
        // registry, which receives the replicated completion ack on every
        // sequencer-group member.
        let txn_id = TxnId::new(assignment.epoch, assignment.position);
        let report = await_completion(registry, txn_id, assignment.participants, deadline).await?;

        match report.outcome {
            // Return the completed txn's id so the caller can drain the applied
            // Response (RETURNING rows) the scheduler deposited before the ack,
            // and the participants' reports for a participant on another node.
            AttemptOutcome::Completed => {
                return Ok(DependentOutcome::Committed {
                    txn_id,
                    ack_results: report.ack_results,
                });
            }
            // Terminal, NON-retryable: the global cross-shard verdict was ABORT
            // for a reason a fresh reconnaissance cannot change, so surface it
            // to the client immediately instead of burning retries. The
            // verdict's cause picks the error: a stale read-set is SQLSTATE
            // 40001, a refused stage is its own refusal, a participant error
            // is not a conflict, and rejected plans are an internal error.
            // `PredictionDrift` and `PartsLost` retry, in the
            // arm below: a multi-part transaction whose parts a leader change
            // lost staged nothing anywhere.
            AttemptOutcome::Aborted(cause)
                if cause.reason != AbortReason::PredictionDrift
                    && cause.reason != AbortReason::PartsLost =>
            {
                return Err(calvin_abort_error(cause));
            }
            AttemptOutcome::Aborted(cause) => {
                // A refusal beside the retried cause drew sequence values
                // that stand, though the attempt is retried.
                record_refused_sequences(&cause);
                // A participant found state other than the reconnaissance
                // predicted and wrote nothing, or the parts were lost. Every
                // participant released the attempt's locks before it acked,
                // so a FRESH reconnaissance is safe — and necessary, since the
                // stale prediction can never converge under drift.
                if budget.exhausted() {
                    return Err(Error::OllpExhausted {
                        retries: budget.max_retries(),
                        cause: OllpExhaustedCause::PredicateDrift,
                    });
                }
                if let Err(budget_err) = budget.spend().await {
                    return Err(Error::OllpExhausted {
                        retries: budget.spent(),
                        cause: pre_admission_cause(budget_err),
                    });
                }
                predicted = rescan().await?;
            }
        }
    }
}

#[cfg(test)]
#[path = "retry_loop_tests.rs"]
mod tests;
