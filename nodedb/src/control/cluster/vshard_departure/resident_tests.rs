use super::*;

/// Data groups 1 and 2 over nodes 1..=3, every node a voter of both.
fn table() -> RoutingTable {
    RoutingTable::uniform(2, &[1, 2, 3], 3)
}

fn vshards(routing: &RoutingTable, group_id: u64) -> BTreeSet<u32> {
    routing.vshards_for_group(group_id).into_iter().collect()
}

#[test]
fn a_voter_holds_every_vshard_of_its_groups() {
    let rt = table();
    let residency = ResidencyView::of(1, &HashSet::new(), &rt);
    let all: BTreeSet<u32> = vshards(&rt, 1).union(&vshards(&rt, 2)).copied().collect();
    assert_eq!(residency.resident, all);
}

#[test]
fn a_left_group_leaves_its_vshards() {
    let mut rt = table();
    rt.set_placement(1, vec![2, 3]);
    rt.set_group_members(1, vec![2, 3]);
    let residency = ResidencyView::of(1, &HashSet::new(), &rt);
    assert_eq!(residency.resident, vshards(&rt, 2));
    let left: Vec<u32> = vshards(&rt, 1).into_iter().collect();
    assert_eq!(residency.groups_of(&left), BTreeSet::from([1]));
}

#[test]
fn a_mount_a_learner_or_a_placement_keeps_the_vshards() {
    let mut rt = table();
    rt.set_group_members(1, vec![2, 3]);
    // Still mounted: the replica applies the group's log.
    let mounted = HashSet::from([1]);
    assert!(
        ResidencyView::of(1, &mounted, &rt)
            .resident
            .is_superset(&vshards(&rt, 1))
    );
    // A learner replicates the group.
    rt.set_group_learners(1, vec![1]);
    assert!(
        ResidencyView::of(1, &HashSet::new(), &rt)
            .resident
            .is_superset(&vshards(&rt, 1))
    );
    // A placement naming the node: a replica is entering.
    rt.set_group_learners(1, Vec::new());
    rt.set_placement(1, vec![1, 2, 3]);
    assert!(
        ResidencyView::of(1, &HashSet::new(), &rt)
            .resident
            .is_superset(&vshards(&rt, 1))
    );
}
