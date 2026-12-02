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
mod tests {
    use nodedb_types::Value;

    use super::super::fixtures::{
        contract, create_sequence, division_by_zero, image_rows, nextval, sequence_next, txn_class,
    };
    use super::*;
    use crate::control::cluster::calvin::scheduler::driver::core::test_support::build_test_scheduler;

    fn job(
        shared: &Arc<SharedState>,
        tx_class: Arc<TxClass>,
        rows: usize,
        transcripts: &Arc<TxnTranscripts>,
    ) -> ReturningJob {
        ReturningJob {
            shared: Arc::clone(shared),
            tx_class,
            steps: vec![EvalStep::Plan(0)],
            plans: BTreeMap::from([(0, image_rows(rows))]),
            transcripts: Arc::clone(transcripts),
        }
    }

    /// `job` for plan 0 after an earlier plan's `effects`.
    fn seeded(
        shared: &Arc<SharedState>,
        tx_class: Arc<TxClass>,
        effects: Vec<FrozenSequenceEffect>,
    ) -> ReturningJob {
        let mut seeded = job(shared, tx_class, 1, &Arc::default());
        seeded.steps.insert(0, EvalStep::Seed(effects));
        seeded
    }

    fn currval_plus_one(sequence: &str) -> nodedb_types::ReturningItem {
        use nodedb_query::expr::{BinaryOp, SqlExpr};
        nodedb_types::ReturningItem::Computed {
            name: "n".into(),
            expression: zerompk::to_msgpack_vec(&SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Function {
                    name: "currval".into(),
                    args: vec![SqlExpr::Literal(Value::String(sequence.into()))],
                }),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Integer(1))),
            })
            .expect("encode expression"),
        }
    }

    /// An earlier plan's `nextval`, seeded into the session, is the
    /// `currval` a later list reads inside an expression. A later `setval`
    /// seed replaces it.
    #[tokio::test]
    async fn a_seeded_change_is_the_currval_a_later_list_reads() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let tx_class = txn_class(contract(vec![currval_plus_one("s")], 10));
        let nextval_7 = FrozenSequenceEffect::Nextval {
            name: "s".into(),
            value: 7,
        };
        let frozen = evaluate(seeded(
            &scheduler.shared,
            Arc::clone(&tx_class),
            vec![nextval_7.clone()],
        ))
        .expect("evaluation");
        assert_eq!(frozen[&0].shaped.rows[0]["n"], Value::Integer(8));

        let setval_40 = FrozenSequenceEffect::Setval {
            name: "s".into(),
            value: 40,
        };
        let frozen = evaluate(seeded(
            &scheduler.shared,
            tx_class,
            vec![nextval_7, setval_40],
        ))
        .expect("evaluation");
        assert_eq!(frozen[&0].shaped.rows[0]["n"], Value::Integer(41));
    }

    /// A `setval` item sets the value and the session's `currval`, and its
    /// result is a change the reply carries.
    #[tokio::test]
    async fn a_setval_item_changes_the_sequence_and_the_currval() {
        use nodedb_query::expr::SqlExpr;
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let setval = nodedb_types::ReturningItem::Computed {
            name: "set".into(),
            expression: zerompk::to_msgpack_vec(&SqlExpr::Function {
                name: "setval".into(),
                args: vec![
                    SqlExpr::Literal(Value::String("s".into())),
                    SqlExpr::Literal(Value::Integer(40)),
                ],
            })
            .expect("encode expression"),
        };
        let tx_class = txn_class(contract(vec![setval, currval_plus_one("s")], 10));
        let frozen =
            evaluate(job(&scheduler.shared, tx_class, 1, &Arc::default())).expect("evaluation");
        let row = &frozen[&0].shaped.rows[0];
        assert_eq!(row["set"], Value::Integer(40));
        assert_eq!(row["n"], Value::Integer(41));
        assert_eq!(
            frozen_effects(&frozen[&0].sequence_effects),
            vec![FrozenSequenceEffect::Setval {
                name: "s".into(),
                value: 40,
            }]
        );
        assert_eq!(
            sequence_next(&scheduler.shared, "s"),
            41,
            "setval positioned s"
        );
    }

    /// With no seed and no snapshot value, `currval` refuses with SQLSTATE
    /// 55000 before the vote, as PostgreSQL does in a fresh session.
    #[tokio::test]
    async fn a_currval_with_no_value_refuses_as_not_yet_defined() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let tx_class = txn_class(contract(vec![currval_plus_one("s")], 10));
        let refusal = evaluate(seeded(&scheduler.shared, tx_class, Vec::new()))
            .expect_err("currval is not yet defined");
        assert!(
            matches!(
                *refusal.code,
                ErrorCode::ObjectNotInPrerequisiteState { .. }
            ),
            "{refusal:?}"
        );
        assert_eq!(
            refusal.sequences.map(|sequences| sequences.effects),
            Some(Vec::new())
        );
    }

    /// A refusal carries the seeded changes before the failed plan's own,
    /// so the writer's session ends where the statements left it.
    #[tokio::test]
    async fn a_refusal_carries_the_seeds_before_its_own_draws() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let tx_class = txn_class(contract(vec![nextval("s"), division_by_zero()], 10));
        let seed = FrozenSequenceEffect::Setval {
            name: "s".into(),
            value: 20,
        };
        let refusal = evaluate(seeded(&scheduler.shared, tx_class, vec![seed.clone()]))
            .expect_err("the division refuses");
        assert_eq!(
            refusal.sequences.map(|sequences| sequences.effects),
            Some(vec![
                seed,
                FrozenSequenceEffect::Nextval {
                    name: "s".into(),
                    value: 1,
                },
            ])
        );
    }

    #[tokio::test]
    async fn a_failing_expression_refuses_with_its_sqlstate_code() {
        let (scheduler, _dir) = build_test_scheduler(7);
        let tx_class = txn_class(contract(vec![division_by_zero()], 10));
        let outcome = evaluate(job(&scheduler.shared, tx_class, 1, &Arc::default()));
        let refusal = outcome.expect_err("10/0 refuses");
        assert_eq!(*refusal.code, ErrorCode::DivisionByZero);
    }

    /// A refusal keeps the values its evaluation drew before the failing
    /// item, in invocation order. A replay of the refused evaluation draws
    /// none and refuses with the same values.
    #[tokio::test]
    async fn a_refusal_carries_the_values_drawn_before_it() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let tx_class = txn_class(contract(vec![nextval("s"), division_by_zero()], 10));
        let transcripts = Arc::default();
        let refusal = evaluate(job(
            &scheduler.shared,
            Arc::clone(&tx_class),
            2,
            &transcripts,
        ))
        .expect_err("the division refuses");
        assert_eq!(*refusal.code, ErrorCode::DivisionByZero);
        let sequences = refusal.sequences.as_ref().expect("the refusal drew");
        assert_eq!(
            (sequences.database_id, sequences.tenant_id),
            (tx_class.database_id, tx_class.tenant_id)
        );
        assert_eq!(
            sequences.effects,
            vec![FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 1,
            }],
            "the first row draws, then its division fails"
        );
        let replay = evaluate(job(&scheduler.shared, tx_class, 2, &transcripts))
            .expect_err("the replay refuses");
        assert_eq!(replay.sequences, refusal.sequences);
        assert_eq!(sequence_next(&scheduler.shared, "s"), 2, "one call in all");
    }

    #[tokio::test]
    async fn rows_past_the_contract_limit_refuse_the_slice() {
        let (scheduler, _dir) = build_test_scheduler(7);
        let tx_class = txn_class(contract(vec![nextval("s")], 1));
        create_sequence(&scheduler.shared, "s");
        let outcome = evaluate(job(&scheduler.shared, tx_class, 2, &Arc::default()));
        let refusal = outcome.expect_err("two rows exceed a limit of one");
        assert!(
            matches!(
                refusal.code.as_ref(),
                ErrorCode::ExecutionLimitExceeded { detail } if detail == "RETURNING rows 2 exceeds limit 1"
            ),
            "{refusal:?}"
        );
        assert_eq!(
            sequence_next(&scheduler.shared, "s"),
            1,
            "the limit refuses before any sequence call"
        );
    }

    #[tokio::test]
    async fn a_second_evaluation_replays_without_a_new_nextval() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let tx_class = txn_class(contract(vec![nextval("s")], 10));
        let transcripts = Arc::default();
        let first = evaluate(job(
            &scheduler.shared,
            Arc::clone(&tx_class),
            2,
            &transcripts,
        ))
        .expect("first evaluation");
        let replay = evaluate(job(&scheduler.shared, tx_class, 2, &transcripts)).expect("replay");
        assert_eq!(first[&0].payload, replay[&0].payload);
        assert_eq!(
            first[&0]
                .shaped
                .rows
                .iter()
                .map(|row| row["n"].clone())
                .collect::<Vec<_>>(),
            vec![Value::Integer(1), Value::Integer(2)]
        );
        assert_eq!(first[&0].sequence_effects.len(), 2);
        assert_eq!(replay[&0].sequence_effects, first[&0].sequence_effects);
        assert_eq!(sequence_next(&scheduler.shared, "s"), 3, "two calls in all");
    }

    /// The announced columns name and type the frozen cells.
    #[tokio::test]
    async fn announced_columns_name_and_type_the_frozen_cells() {
        let (scheduler, _dir) = build_test_scheduler(7);
        create_sequence(&scheduler.shared, "s");
        let mut announced = contract(vec![nextval("s")], 10);
        announced.plans[0].announced = Some(vec![AnnouncedColumn {
            name: "next_id".into(),
            ty: "int8".into(),
        }]);
        let frozen = evaluate(job(
            &scheduler.shared,
            txn_class(announced),
            1,
            &Arc::default(),
        ))
        .expect("evaluation");
        let shaped = &frozen[&0].shaped;
        assert_eq!(shaped.columns, ["next_id"]);
        assert_eq!(shaped.column_types, [DdlColType::Int8]);
        assert_eq!(shaped.rows[0]["next_id"], Value::Integer(1));

        let mut unknown = contract(vec![nextval("s")], 10);
        unknown.plans[0].announced = Some(vec![AnnouncedColumn {
            name: "n".into(),
            ty: "int128".into(),
        }]);
        let refusal = evaluate(job(
            &scheduler.shared,
            txn_class(unknown),
            1,
            &Arc::default(),
        ))
        .expect_err("an unknown type refuses");
        assert!(matches!(*refusal.code, ErrorCode::Internal { .. }));
    }

    #[tokio::test]
    async fn images_with_no_contract_entry_refuse_as_internal() {
        let (scheduler, _dir) = build_test_scheduler(7);
        let tx_class = txn_class(contract(vec![division_by_zero()], 10));
        let mut job = job(&scheduler.shared, tx_class, 0, &Arc::default());
        job.plans = BTreeMap::from([(4, image_rows(1))]);
        let refusal = evaluate(job).expect_err("plan 4 has no entry");
        assert!(matches!(*refusal.code, ErrorCode::Internal { .. }));
    }
}
