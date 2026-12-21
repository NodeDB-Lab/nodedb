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
