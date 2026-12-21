// SPDX-License-Identifier: BUSL-1.1

//! Evaluate the `RETURNING` lists of a staged slice before its leader votes.
//!
//! Every input comes from the txn's contract, the stage's images, and the
//! sequence changes of earlier plans: this slice's stored plans, and the
//! changes other participants sent through the vShard's log. So the
//! evaluation reads nothing the log did not fix. Sequence calls go through
//! the txn's transcripts: a later evaluation of the same txn replays the
//! first one's results.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_cluster::calvin::types::{AnnouncedColumn, TxClass};

use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::calvin::refusal::RefusedSequences;
use crate::control::cluster::calvin::scheduler::driver::returning_transcripts::TxnTranscripts;
use crate::control::sequence::{SessionSequenceAccess, SessionSequenceValues};
use crate::control::server::response_shape::schema::{OutputColumn, OutputSchema};
use crate::control::server::response_shape::types::DdlColType;
use crate::control::server::shared::returning::precommit::{
    FrozenReturningReply, PrecommitReturning, PreparedReturningRow, ReturningLimits,
    finalize_returning,
};
use crate::control::server::shared::returning::transcript::{AccessorInvocation, SequenceEffect};
use crate::control::state::SharedState;
use crate::control::wal_replication::types::FrozenSequenceEffect;

/// The inputs of one evaluation. Every field is owned, so the evaluation
/// runs off the scheduler loop.
pub(super) struct ReturningJob {
    pub shared: Arc<SharedState>,
    /// The txn's class, which holds its contract.
    pub tx_class: Arc<TxClass>,
    /// What the evaluation does, in order.
    pub steps: Vec<EvalStep>,
    /// The images of each plan `steps` evaluates, keyed by the plan's index
    /// in the class's plan batch.
    pub plans: BTreeMap<u32, Vec<PreparedReturningRow>>,
    pub transcripts: Arc<TxnTranscripts>,
}

/// One step of an evaluation.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum EvalStep {
    /// Give the session the sequence changes of an earlier plan, in order:
    /// each sets the `currval` of its sequence.
    Seed(Vec<FrozenSequenceEffect>),
    /// Evaluate the list of the plan at this index.
    Plan(u32),
}

/// Why an evaluation refuses its slice: the code the abort vote carries,
/// the text the leader keeps as the stage error, and the sequence results
/// the evaluation drew before it failed. Those results stand, as in
/// PostgreSQL, so the vote carries them to the writer's session. The code
/// is boxed so the refusal stays small as the error of a `Result`.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ReturningRefusal {
    pub code: Box<ErrorCode>,
    pub detail: String,
    /// `None` for a refusal raised before any plan evaluated.
    pub sequences: Option<RefusedSequences>,
    /// Whether the abort vote carries the refusal to the client. A slice
    /// that refuses because another participant refused or timed out
    /// carries none, so the verdict reports the cause.
    pub reported: bool,
}

impl ReturningRefusal {
    /// A refusal for a fault of the slice itself, not of the evaluation.
    pub(super) fn internal(detail: String) -> Self {
        Self {
            code: Box::new(ErrorCode::Internal {
                detail: detail.clone(),
            }),
            detail,
            sequences: None,
            reported: true,
        }
    }

    /// A refusal that follows another participant's refusal or the
    /// barrier's timeout. Its vote carries no refusal.
    pub(super) fn follows(detail: String) -> Self {
        Self {
            reported: false,
            ..Self::internal(detail)
        }
    }

    /// The refusal of `error`, raised by the list of the plan at `index`
    /// after the evaluation drew `sequences`. The code keeps the error's
    /// SQLSTATE.
    fn of_plan(index: u32, error: crate::Error, sequences: RefusedSequences) -> Self {
        let detail = format!("RETURNING of plan {index}: {error}");
        Self {
            code: Box::new(ErrorCode::from(error)),
            detail,
            sequences: Some(sequences),
            reported: true,
        }
    }
}

/// The wire form of `effects`, in invocation order. A `currval` changes no
/// sequence, so it has none.
pub(super) fn frozen_effects(effects: &[SequenceEffect]) -> Vec<FrozenSequenceEffect> {
    effects
        .iter()
        .filter_map(|(invocation, value)| match invocation {
            AccessorInvocation::Nextval(name) => Some(FrozenSequenceEffect::Nextval {
                name: name.clone(),
                value: *value,
            }),
            AccessorInvocation::Setval(name, _) => Some(FrozenSequenceEffect::Setval {
                name: name.clone(),
                value: *value,
            }),
            AccessorInvocation::Currval(_) => None,
        })
        .collect()
}

/// The frozen reply of each evaluated plan, keyed by plan index, or the
/// refusal of the first plan that failed.
pub(super) type ReturningOutcome = Result<BTreeMap<u32, FrozenReturningReply>, ReturningRefusal>;

/// Run the steps of `job` in order.
///
/// The steps share one statement-local session, seeded with the `currval`
/// snapshot the contract carries, then with each seed step's changes. A
/// refusal carries every change the session took, the seeds included, so
/// the writer's session ends where the failed statement left it. The
/// evaluation holds the txn's transcripts for its whole run. A `nextval`
/// can wait on a range reservation, so this runs on a blocking thread.
pub(super) fn evaluate(job: ReturningJob) -> ReturningOutcome {
    let ReturningJob {
        shared,
        tx_class,
        steps,
        mut plans,
        transcripts,
    } = job;
    let Some(contract) = tx_class.returning.as_ref() else {
        return Ok(BTreeMap::new());
    };
    if let Some(index) = plans
        .keys()
        .find(|index| !contract.plans.iter().any(|plan| plan.plan_index == **index))
    {
        return Err(ReturningRefusal::internal(format!(
            "calvin RETURNING: plan {index} has images but no contract entry"
        )));
    }
    let _evaluation = transcripts.evaluation();
    let database_id = tx_class.database_id;
    let tenant_id = tx_class.tenant_id;
    let session = Arc::new(SessionSequenceValues::new());
    for value in &contract.sequence_values {
        session.record(
            database_id.as_u64(),
            tenant_id.as_u64(),
            &value.name,
            value.value,
        );
    }
    let sequences = SessionSequenceAccess::new(
        &shared.sequence_registry,
        Some(Arc::clone(&session)),
        database_id,
        tenant_id,
    );
    let crs_set = crate::control::crs_context::crs_set_for(&shared);
    let mut frozen = BTreeMap::new();
    // The sequence changes the session took so far. A refusal carries them
    // with the failed plan's own.
    let mut drawn = Vec::new();
    for step in steps {
        let index = match step {
            EvalStep::Seed(effects) => {
                record_all(&session, &tx_class, &effects);
                drawn.extend(effects);
                continue;
            }
            EvalStep::Plan(index) => index,
        };
        let Some(plan) = contract.plan(index) else {
            return Err(ReturningRefusal::internal(format!(
                "calvin RETURNING: plan {index} has no contract entry"
            )));
        };
        let Some(rows) = plans.remove(&index) else {
            return Err(ReturningRefusal::internal(format!(
                "calvin RETURNING: plan {index} has no images"
            )));
        };
        let redaction =
            shared
                .redaction
                .snapshot_rules(tenant_id, &plan.collection, &contract.roles);
        let announced = plan
            .announced
            .as_deref()
            .map(|columns| announced_schema(plan.plan_index, columns))
            .transpose()?;
        let request = PrecommitReturning {
            spec: &plan.spec,
            source_columns: &plan.source_columns,
            redaction: &redaction,
            sequences: &sequences,
            projection: announced.as_ref(),
            crs_set: crs_set.as_ref(),
            limits: ReturningLimits::from_contract(&plan.limits),
        };
        let transcript = transcripts.plan(plan.plan_index);
        let reply = match finalize_returning(&request, rows, &transcript) {
            Ok(reply) => reply,
            Err(error) => {
                // The transcript keeps the calls the failed evaluation made.
                drawn.extend(frozen_effects(&transcript.sequence_effects()));
                let refused = RefusedSequences {
                    database_id,
                    tenant_id,
                    effects: drawn,
                };
                return Err(ReturningRefusal::of_plan(plan.plan_index, error, refused));
            }
        };
        let effects = frozen_effects(&reply.sequence_effects);
        // A replayed transcript answers without the session, so the session
        // takes the plan's changes here: a later plan reads them either way.
        record_all(&session, &tx_class, &effects);
        drawn.extend(effects);
        frozen.insert(plan.plan_index, reply);
    }
    Ok(frozen)
}

/// Give `session` every change of `effects`, in order, in `tx_class`'s
/// database and tenant.
fn record_all(
    session: &SessionSequenceValues,
    tx_class: &TxClass,
    effects: &[FrozenSequenceEffect],
) {
    for effect in effects {
        let (name, value) = effect.name_value();
        session.record(
            tx_class.database_id.as_u64(),
            tx_class.tenant_id.as_u64(),
            name,
            value,
        );
    }
}

/// The output schema `columns`, the columns plan `plan_index`'s statement
/// announced. The evaluation answers each cell under its column's name and
/// type, as the coordinator's shaping of the same statement does.
fn announced_schema(
    plan_index: u32,
    columns: &[AnnouncedColumn],
) -> Result<OutputSchema, ReturningRefusal> {
    let columns = columns
        .iter()
        .map(|column| {
            let ty = DdlColType::from_wire_name(&column.ty).ok_or_else(|| {
                ReturningRefusal::internal(format!(
                    "calvin RETURNING: plan {plan_index} announces column '{}' of the unknown \
                     type '{}'",
                    column.name, column.ty
                ))
            })?;
            Ok(OutputColumn {
                display_name: column.name.clone(),
                lookup_key: column.name.clone(),
                ty,
            })
        })
        .collect::<Result<Vec<_>, ReturningRefusal>>()?;
    Ok(OutputSchema {
        columns,
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    })
}

#[cfg(test)]
#[path = "evaluate_tests.rs"]
mod tests;
