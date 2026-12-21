use super::*;

#[test]
fn a_later_write_starts_a_new_version_at_its_ordinal() {
    assert_eq!(VersionStamp::of(10, 5), VersionStamp::NewVersion(10));
}

#[test]
fn the_same_ordinal_replaces_in_place() {
    assert_eq!(VersionStamp::of(5, 5), VersionStamp::SameVersion);
}

#[test]
fn an_older_ordinal_stamps_one_above_the_stored_version() {
    assert_eq!(VersionStamp::of(3, 5), VersionStamp::NewVersion(6));
}
