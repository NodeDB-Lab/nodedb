use super::*;

#[test]
fn the_database_is_the_occurrence() {
    let first = MirrorStatusUnread {
        database_id: 1,
        error_class: "storage",
    };
    let second = MirrorStatusUnread {
        database_id: 2,
        error_class: "storage",
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
}
