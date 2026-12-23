use super::*;
use crate::control::security::audit::AuditLog;

fn chain_of(details: &[&str]) -> (Vec<AuditEntry>, String) {
    let mut log = AuditLog::new(1_000);
    for detail in details {
        log.record(AuditEvent::AdminAction, None, "src", detail);
    }
    (
        log.all().iter().cloned().collect(),
        log.last_hash().to_string(),
    )
}

#[test]
fn intact_chain_is_valid() {
    let (entries, tail) = chain_of(&["a", "b", "c"]);
    let report = verify_chain(&entries, 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, 3);
    assert_eq!(report.last_hash, tail);
}

#[test]
fn altered_middle_row_breaks_at_its_successor() {
    let (mut entries, tail) = chain_of(&["a", "b", "c", "d"]);
    entries[1].detail = "tampered".to_string();
    let report = verify_chain(&entries, 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, Some(3));
}

#[test]
fn altered_prev_hash_breaks_at_that_row() {
    let (mut entries, tail) = chain_of(&["a", "b", "c"]);
    entries[1].prev_hash = "0".repeat(64);
    let report = verify_chain(&entries, 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, Some(2));
}

#[test]
fn altered_newest_row_breaks_against_the_tail_hash() {
    let (mut entries, tail) = chain_of(&["a", "b", "c"]);
    entries[2].detail = "tampered".to_string();
    let report = verify_chain(&entries, 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, Some(3));
}

#[test]
fn deleted_row_breaks_at_the_next_row() {
    let (mut entries, tail) = chain_of(&["a", "b", "c", "d"]);
    entries.remove(1);
    let report = verify_chain(&entries, 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, Some(3));
}

#[test]
fn unanchored_truncated_head_is_broken() {
    let (entries, tail) = chain_of(&["a", "b", "c"]);
    let report = verify_chain(&entries[1..], 1, u64::MAX, &tail);
    assert_eq!(report.broken_at, Some(2));
}

#[test]
fn pruned_head_with_checkpoint_is_valid() {
    let mut log = AuditLog::new(1_000);
    log.record(AuditEvent::AdminAction, None, "src", "a");
    log.record(AuditEvent::AdminAction, None, "src", "b");
    log.record(AuditEvent::AdminAction, None, "src", "c");
    let anchor = hash_entry(&log.all()[1]);
    log.record(
        AuditEvent::AuditCheckpoint,
        None,
        "retention",
        &checkpoint_detail(2, 3, &anchor),
    );
    log.record(AuditEvent::AdminAction, None, "src", "d");
    let survivors: Vec<AuditEntry> = log.all().iter().skip(2).cloned().collect();
    let report = verify_chain(&survivors, 1, u64::MAX, log.last_hash());
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, 3);
}

#[test]
fn range_uses_earlier_entries_for_its_first_link() {
    let (entries, tail) = chain_of(&["a", "b", "c", "d"]);
    let report = verify_chain(&entries, 3, 3, &tail);
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, 1);
}

#[test]
fn range_past_tail_checks_zero_entries() {
    let (entries, tail) = chain_of(&["a", "b", "c"]);
    let report = verify_chain(&entries, 900_000, 900_010, &tail);
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, 0);
}

#[test]
fn inverted_range_checks_zero_entries() {
    let (entries, tail) = chain_of(&["a", "b", "c"]);
    let report = verify_chain(&entries, 3, 1, &tail);
    assert_eq!(report.broken_at, None);
    assert_eq!(report.checked, 0);
}
