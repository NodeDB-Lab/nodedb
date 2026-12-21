use super::*;

#[test]
fn skipped_row_grouping_ignores_the_scope_ids() {
    let first = QuotaRowNotInstalled {
        cause: "undecodable",
        scope: "tenant",
        database_id: 4,
        tenant_id: Some(9),
        detail: "value did not decode",
    };
    let second = QuotaRowNotInstalled {
        database_id: 77,
        tenant_id: Some(1),
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=undecodable;scope=tenant");
}

#[test]
fn skipped_row_grouping_separates_the_two_causes() {
    let undecodable = QuotaRowNotInstalled {
        cause: "undecodable",
        scope: "database",
        database_id: 4,
        tenant_id: None,
        detail: "value did not decode",
    };
    let invalid = QuotaRowNotInstalled {
        cause: "invalid_record",
        ..undecodable
    };
    assert_ne!(undecodable.grouping_key(), invalid.grouping_key());
}

#[test]
fn write_failure_grouping_drops_the_errno_text() {
    let full = QuotaRowWriteFailed {
        operation: "write_database_quota",
        database_id: 1,
        tenant_id: None,
        error_class: "catalog",
    };
    let denied = QuotaRowWriteFailed {
        database_id: 900,
        ..full
    };
    assert_eq!(full.grouping_key(), denied.grouping_key());
    assert_eq!(full.grouping_key(), "op=write_database_quota;cause=catalog");
}

#[test]
fn replay_and_purge_group_by_scope() {
    let aborted = QuotaScopeReplayAborted {
        scope: "tenant",
        error_class: "catalog",
    };
    assert_eq!(aborted.grouping_key(), "scope=tenant;cause=catalog");
    let purge = QuotaScopePurgeIncomplete {
        scope: "database",
        database_id: Some(3),
        tenant_id: None,
        error_class: "catalog",
    };
    let other = QuotaScopePurgeIncomplete {
        database_id: Some(88),
        ..purge
    };
    assert_eq!(purge.grouping_key(), other.grouping_key());
}
