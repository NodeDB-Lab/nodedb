use nodedb_cluster::calvin::types::ReturningContractLimits;
use nodedb_query::expr::BinaryOp;

use super::*;

fn accessor(function: &str, sequence: &str) -> SqlExpr {
    SqlExpr::Function {
        name: function.into(),
        args: vec![SqlExpr::Literal(Value::String(sequence.into()))],
    }
}

fn computed(expression: SqlExpr) -> ReturningItem {
    ReturningItem::Computed {
        name: "x".into(),
        expression: zerompk::to_msgpack_vec(&expression).expect("encode expression"),
    }
}

fn list(items: Vec<SqlExpr>) -> PlanAccessors {
    PlanAccessors::of(&ReturningSpec {
        columns: ReturningColumns::Named(items.into_iter().map(computed).collect()),
        precommit: None,
    })
    .expect("read the accessors")
}

fn entry(plan_index: u32, vshards: &[u32]) -> PlanReturning {
    PlanReturning {
        plan_index,
        collection: "c".into(),
        spec: ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: None,
        },
        source_columns: Vec::new(),
        limits: ReturningContractLimits {
            rows: 1,
            columns: 1,
            cells: 1,
            payload_bytes: 1,
        },
        announced: None,
        vshards: vshards.to_vec(),
        sequence_after: Vec::new(),
    }
}

fn order(plans: Vec<(u32, Vec<u32>, PlanAccessors)>) -> Vec<Vec<u32>> {
    let (mut entries, accessors): (Vec<_>, Vec<_>) = plans
        .into_iter()
        .map(|(index, vshards, accessors)| (entry(index, &vshards), accessors))
        .unzip();
    order_sequences(&mut entries, &accessors);
    entries
        .into_iter()
        .map(|entry| entry.sequence_after)
        .collect()
}

/// A `currval` inside an expression follows the earlier `nextval`.
#[test]
fn a_currval_in_an_expression_follows_an_earlier_nextval() {
    let plus_one = SqlExpr::BinaryOp {
        left: Box::new(accessor("currval", "s")),
        op: BinaryOp::Add,
        right: Box::new(SqlExpr::Literal(Value::Integer(1))),
    };
    let after = order(vec![
        (0, vec![3], list(vec![accessor("nextval", "s")])),
        (1, vec![5], list(vec![plus_one])),
    ]);
    assert_eq!(after, vec![vec![], vec![0]]);
}

/// A later `nextval` follows an earlier `nextval` or `setval` of the
/// same sequence, so its values come after the earlier ones.
#[test]
fn a_later_change_follows_every_earlier_change() {
    let after = order(vec![
        (0, vec![3], list(vec![accessor("nextval", "s")])),
        (1, vec![5], list(vec![accessor("setval", "S")])),
        (2, vec![3], list(vec![accessor("nextval", "s")])),
    ]);
    assert_eq!(after, vec![vec![], vec![0], vec![0, 1]]);
}

/// A list of another sequence, or one that only reads, orders nothing
/// after itself, and a reader follows no earlier reader.
#[test]
fn independent_lists_stay_parallel() {
    let after = order(vec![
        (0, vec![3], list(vec![accessor("currval", "s")])),
        (1, vec![5], list(vec![accessor("nextval", "t")])),
        (2, vec![7], list(vec![accessor("currval", "s")])),
        (3, vec![9], PlanAccessors::default()),
    ]);
    assert_eq!(after, vec![Vec::<u32>::new(); 4]);
}

/// A list that names its sequence at run time follows every earlier
/// change, and every later accessor follows it.
#[test]
fn a_run_time_name_follows_and_precedes_every_accessor() {
    let dynamic = SqlExpr::Function {
        name: "nextval".into(),
        args: vec![SqlExpr::Column("seq".into())],
    };
    let after = order(vec![
        (0, vec![3], list(vec![accessor("nextval", "a")])),
        (1, vec![5], list(vec![dynamic])),
        (2, vec![7], list(vec![accessor("currval", "b")])),
    ]);
    assert_eq!(after, vec![vec![], vec![0], vec![0, 1]]);
}

/// A plan that follows a later change of another sequence follows what
/// that change followed: plan 2 reads `t`, plan 1 changed `t` after
/// plan 0's change of `s`, so plan 2 seeds both in order.
#[test]
fn the_order_closes_over_earlier_plans() {
    let both = vec![accessor("nextval", "s"), accessor("nextval", "t")];
    let after = order(vec![
        (0, vec![3], list(vec![accessor("nextval", "s")])),
        (1, vec![5], list(both)),
        (2, vec![7], list(vec![accessor("currval", "t")])),
    ]);
    assert_eq!(after, vec![vec![], vec![0], vec![0, 1]]);
}

/// A changing plan on several vShards follows itself. A reading one, or
/// one on a single vShard, does not.
#[test]
fn a_changing_plan_on_several_vshards_follows_itself() {
    let after = order(vec![
        (0, vec![3, 5], list(vec![accessor("nextval", "s")])),
        (1, vec![3, 5], list(vec![accessor("currval", "t")])),
        (2, vec![7], list(vec![accessor("nextval", "u")])),
    ]);
    assert_eq!(after, vec![vec![0], vec![], vec![]]);
}

/// A star or a plain column holds no accessor.
#[test]
fn a_list_with_no_accessor_touches_nothing() {
    let accessors = PlanAccessors::of(&ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Star,
            ReturningItem::Column {
                name: "id".into(),
                alias: None,
            },
        ]),
        precommit: None,
    })
    .expect("read the accessors");
    assert_eq!(accessors, PlanAccessors::default());
}
