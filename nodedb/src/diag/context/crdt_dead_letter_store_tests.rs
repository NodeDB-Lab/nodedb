use super::*;

#[test]
fn a_store_error_groups_by_its_cause_alone() {
    let first = CrdtDeadLetterNotStored {
        database_id: 1,
        tenant_id: 2,
        collection: "users",
        constraint: "users_email_unique",
        source_lsn: 11,
        error_class: "redb",
    };
    let second = CrdtDeadLetterNotStored {
        database_id: 3,
        tenant_id: 4,
        collection: "orders",
        constraint: "orders_fk",
        source_lsn: 90,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=redb");
}

#[test]
fn a_refused_restore_groups_by_its_cause_alone() {
    let first = CrdtDeadLetterNotRestored {
        tenant_id: 2,
        source_lsn: Some(11),
        error_class: "dead-letter queue full",
    };
    let second = CrdtDeadLetterNotRestored {
        tenant_id: 9,
        source_lsn: None,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
}
