use super::*;

fn reply() -> CalvinFrozenReply {
    CalvinFrozenReply {
        epoch: 4,
        position: 2,
        vshard: 9,
        plans: vec![
            FrozenPlanReply {
                plan_index: 0,
                payload: vec![0x90],
                column_types: vec!["int8".into()],
                sequence_effects: vec![FrozenSequenceEffect::Nextval {
                    name: "s".into(),
                    value: 3,
                }],
                rejected: None,
            },
            FrozenPlanReply {
                plan_index: 3,
                payload: vec![0x91],
                column_types: Vec::new(),
                sequence_effects: vec![FrozenSequenceEffect::Setval {
                    name: "s".into(),
                    value: 10,
                }],
                rejected: Some(FrozenRejection {
                    collection: "metrics".into(),
                    lines: 2,
                }),
            },
        ],
    }
}

/// A copy that keeps every stored plan and adds one extends the row. A
/// copy that changes a stored plan, adds none, or names another txn
/// does not.
#[test]
fn a_later_round_extends_the_stored_reply() {
    let full = reply();
    let first = CalvinFrozenReply {
        plans: vec![full.plans[0].clone()],
        ..full.clone()
    };
    assert_eq!(first.extended_by(&full), Some(full.clone()));
    assert_eq!(full.extended_by(&full), None, "no new plan");
    assert_eq!(full.extended_by(&first), None, "a shorter copy");
    let mut changed = full.clone();
    changed.plans[0].payload = vec![0x91];
    assert_eq!(first.extended_by(&changed), None, "a changed plan");
    let other = CalvinFrozenReply {
        position: 9,
        ..full.clone()
    };
    assert_eq!(first.extended_by(&other), None, "another txn");
    assert!(full.holds_plan(3) && !first.holds_plan(3));
}

#[test]
fn a_frozen_reply_round_trips() {
    let stored = reply().to_bytes().expect("encode");
    assert_eq!(
        CalvinFrozenReply::from_bytes(&stored).expect("decode"),
        reply()
    );
}

/// The union holds every plan of every participant, by plan index, and
/// by vShard within one plan index.
#[test]
fn the_union_holds_every_plan_in_statement_order() {
    let at = |vshard: u32, indexes: &[u32]| CalvinFrozenReply {
        vshard,
        plans: indexes
            .iter()
            .map(|index| FrozenPlanReply {
                plan_index: *index,
                payload: vec![u8::try_from(vshard).expect("small vshard")],
                ..reply().plans[0].clone()
            })
            .collect(),
        ..reply()
    };
    let union = CalvinFrozenReply::union(vec![at(7, &[1, 2]), at(3, &[0, 2])])
        .expect("one txn")
        .expect("a union");
    assert_eq!(union.vshard, 3);
    let order: Vec<(u32, u8)> = union
        .plans
        .iter()
        .map(|plan| (plan.plan_index, plan.payload[0]))
        .collect();
    assert_eq!(order, vec![(0, 3), (1, 7), (2, 3), (2, 7)]);

    assert!(
        CalvinFrozenReply::union(Vec::new())
            .expect("none")
            .is_none()
    );
    let other_txn = CalvinFrozenReply {
        position: 5,
        ..at(4, &[0])
    };
    assert!(CalvinFrozenReply::union(vec![at(3, &[0]), other_txn]).is_err());
}
