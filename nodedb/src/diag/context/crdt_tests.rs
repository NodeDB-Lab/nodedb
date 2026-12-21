use super::*;

#[test]
fn constraint_install_grouping_ignores_the_collection() {
    let first = ConstraintInstallDeferred {
        database_id: 1,
        tenant_id: 2,
        collection: "users",
        error_class: "deadline exceeded",
    };
    let second = ConstraintInstallDeferred {
        database_id: 9,
        tenant_id: 8,
        collection: "orders",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=deadline exceeded");
}

#[test]
fn dead_letter_grouping_ignores_the_occurrence() {
    let first = CrdtDeadLetterNotEnqueued {
        tenant_id: 1,
        collection: "users",
        constraint: "users_email_unique",
        error_class: "dead-letter queue full",
    };
    let second = CrdtDeadLetterNotEnqueued {
        tenant_id: 7,
        collection: "orders",
        constraint: "orders_fk",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=dead-letter queue full");
}

fn sample() -> HistoryCompactionNotApplied<'static> {
    HistoryCompactionNotApplied {
        stage: "compact_dispatch",
        database_id: 1,
        tenant_id: 2,
        collection: "documents",
        error_class: "dispatch",
    }
}

#[test]
fn grouping_ignores_the_collection_identity() {
    let first = sample();
    let second = HistoryCompactionNotApplied {
        database_id: 90,
        tenant_id: 91,
        collection: "other",
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(
        first.grouping_key(),
        "stage=compact_dispatch;cause=dispatch"
    );
}
