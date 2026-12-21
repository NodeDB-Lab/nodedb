use std::collections::BTreeSet;

use super::*;

fn residency(resident: &[u32]) -> ResidencyView {
    ResidencyView {
        resident: resident.iter().copied().collect::<BTreeSet<u32>>(),
        group_of: BTreeMap::new(),
    }
}

#[test]
fn a_hosted_vshard_that_left_departs_and_a_returning_one_is_hosted() {
    let purged = VShardResidency {
        departed: true,
        barrier_lsn: 7,
        purged: true,
    };
    let rows = BTreeMap::from([
        (1, VShardResidency::HOSTED),
        (2, VShardResidency::HOSTED),
        (3, purged),
    ]);
    let plan = reconcile(&rows, &residency(&[1, 3, 4]));
    assert_eq!(plan.departed, vec![2]);
    assert_eq!(plan.rehosted, vec![3]);
    let mut changes = plan.changes.clone();
    changes.sort_by_key(|(vshard_id, _)| *vshard_id);
    assert_eq!(
        changes,
        vec![
            (2, Some(VShardResidency::DEPARTED)),
            (3, Some(VShardResidency::HOSTED)),
            (4, Some(VShardResidency::HOSTED)),
        ]
    );
}

#[test]
fn a_settled_ledger_changes_nothing() {
    let rows = BTreeMap::from([(1, VShardResidency::HOSTED), (2, VShardResidency::DEPARTED)]);
    assert_eq!(reconcile(&rows, &residency(&[1])), LedgerPlan::default());
}
