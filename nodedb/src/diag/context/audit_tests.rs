use super::*;

#[test]
fn a_bus_lag_groups_by_bus_alone() {
    let first = SecurityBusLagged {
        bus: "user_change_bus",
        dropped: 1,
    };
    let second = SecurityBusLagged {
        bus: "user_change_bus",
        dropped: 9_000,
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "bus=user_change_bus");
}

#[test]
fn grouping_ignores_the_counts() {
    let first = AuditFlushNotPersisted {
        entry_count: 10,
        through_seq: 40,
        error_class: "catalog",
    };
    let second = AuditFlushNotPersisted {
        entry_count: 9_000,
        through_seq: 70_000,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=catalog");
}
