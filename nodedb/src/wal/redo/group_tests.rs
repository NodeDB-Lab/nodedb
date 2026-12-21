use super::*;

fn part(origin: u64, part: u32, parts: u32) -> WriteGroup {
    WriteGroup::part_of(origin, part, parts)
}

/// A record whole at append with two continuations is whole once its
/// last continuation is present, with no part. A cut between the
/// continuations drops the record and the first one.
#[test]
fn a_record_whole_at_append_needs_only_its_continuations() {
    let mut groups = GroupMembership::default();
    groups.observe(71, WriteGroup::continuing_closed(70, 1, 2));
    groups.observe(72, WriteGroup::continuing_closed(70, 2, 2));
    assert!(groups.broken_through(80).is_empty());
    assert_eq!(groups.broken_through(71), vec![70, 71]);
    assert_eq!(
        WriteGroup::continuing_closed(70, 2, 2).closed_continuation(),
        Some((2, 2))
    );
    assert_eq!(WriteGroup::continuing(70, 2).closed_continuation(), None);
}

#[test]
fn a_whole_group_is_kept_and_a_split_one_is_dropped_entire() {
    let mut groups = GroupMembership::default();
    // Forward record at 10, parts at 12 and 15.
    groups.observe(12, part(10, 1, 2));
    groups.observe(15, part(10, 2, 2));
    assert!(groups.broken_through(15).is_empty(), "whole at 15");
    assert_eq!(
        groups.broken_through(13),
        vec![10, 12],
        "a cut between the parts drops the origin and the first part"
    );
    assert_eq!(groups.broken_through(9), Vec::<u64>::new());
}

#[test]
fn an_opening_record_without_parts_is_broken() {
    let mut groups = GroupMembership::default();
    groups.observe(20, WriteGroup::OPENING);
    assert_eq!(groups.broken_through(30), vec![20]);
    groups.observe(22, part(20, 1, 1));
    assert!(groups.broken_through(30).is_empty());
}

/// A forward record at 40 whose announcement at 41 shows no part is a
/// broken group, the announcement with it. Its part makes it whole.
#[test]
fn an_announced_forward_origin_without_parts_is_broken() {
    let mut groups = GroupMembership::default();
    groups.observe(41, WriteGroup::announcing(40));
    assert_eq!(groups.broken_through(50), vec![40, 41]);
    groups.observe(43, part(40, 1, 1));
    assert!(groups.broken_through(50).is_empty());
    assert_eq!(WriteGroup::announcing(40).origin_at(41), 40);
    assert_eq!(WriteGroup::OPENING.origin_at(41), 41);
}

/// A continuation is a member of its record's group: a group cut before
/// its parts drops it with the record.
#[test]
fn a_continuation_falls_with_its_broken_group() {
    let mut groups = GroupMembership::default();
    groups.observe(51, WriteGroup::continuing(50, 1));
    groups.observe(52, WriteGroup::continuing(50, 2));
    groups.observe(53, WriteGroup::announcing(50));
    assert_eq!(groups.broken_through(60), vec![50, 51, 52, 53]);
    groups.observe(55, part(50, 1, 1));
    assert!(groups.broken_through(60).is_empty());
    assert_eq!(WriteGroup::continuing(50, 1).origin_at(51), 50);
}

#[test]
fn a_missing_part_breaks_the_group() {
    let mut groups = GroupMembership::default();
    groups.observe(31, part(30, 1, 3));
    groups.observe(33, part(30, 3, 3));
    assert_eq!(groups.broken_through(40), vec![30, 31, 33]);
}

#[test]
fn records_round_trip() {
    let record = WriteGroupRecord {
        schemas: Vec::new(),
        group: part(7, 1, 1),
        ops: vec![RedoSubRecord {
            record_type: nodedb_wal::record::RecordType::Put as u32,
            payload: vec![1, 2],
        }],
        redo: None,
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(
        WriteGroupRecord::from_bytes(&bytes).expect("decode"),
        record
    );
}
