use super::*;

const DB: DatabaseId = DatabaseId::new(7);

fn add_partitions(assignments: &ConsumerAssignments, count: u32) {
    let mut groups = assignments.groups.write().unwrap();
    let state = groups.get_mut(&(DB, 1, "s".into(), "g".into())).unwrap();
    for partition in 0..count {
        state.partitions.insert(partition);
    }
    state.rebalance();
}

#[test]
fn single_consumer_gets_all_partitions() {
    let assignments = ConsumerAssignments::new();
    assignments.join(DB, 1, "s", "g", "c1");
    add_partitions(&assignments, 4);
    assert_eq!(
        assignments.assigned_partitions(DB, 1, "s", "g", "c1"),
        Some(vec![0, 1, 2, 3])
    );
}

#[test]
fn database_assignments_are_isolated() {
    let assignments = ConsumerAssignments::new();
    assignments.join(DB, 1, "s", "g", "c1");
    assignments.join(DatabaseId::new(8), 1, "s", "g", "c2");
    assert_eq!(assignments.consumer_count(DB, 1, "s", "g"), 1);
    assert_eq!(
        assignments.consumer_count(DatabaseId::new(8), 1, "s", "g"),
        1
    );
}

#[test]
fn leave_triggers_rebalance() {
    let assignments = ConsumerAssignments::new();
    assignments.join(DB, 1, "s", "g", "c1");
    assignments.join(DB, 1, "s", "g", "c2");
    add_partitions(&assignments, 4);
    assignments.leave(DB, 1, "s", "g", "c2");
    assert_eq!(
        assignments
            .assigned_partitions(DB, 1, "s", "g", "c1")
            .unwrap()
            .len(),
        4
    );
    assert!(
        assignments
            .assigned_partitions(DB, 1, "s", "g", "c2")
            .is_none()
    );
}
