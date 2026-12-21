use super::*;

#[test]
fn orphan_grouping_ignores_the_policy_identity() {
    let first = RetentionAutowireOrphaned {
        database_id: 1,
        tenant_id: 2,
        policy: "sensor_policy",
        collection: "sensor_data",
        error_class: "dispatch timeout",
    };
    let second = RetentionAutowireOrphaned {
        database_id: 90,
        tenant_id: 91,
        policy: "other",
        collection: "other_data",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=dispatch timeout");
}
