use super::unique_partition_name;

#[test]
fn distinct_spans_get_distinct_names() {
    let dir = tempfile::tempdir().expect("tempdir");
    let a = unique_partition_name(dir.path(), 1, 2, 10).expect("name");
    let b = unique_partition_name(dir.path(), 3, 4, 11).expect("name");
    assert_ne!(a, b);
    assert!(a.starts_with("ts-"), "boot scan keys on the ts- prefix");
}

/// The defect this guards: a second flush spanning the same timestamps and
/// carrying the same flush LSN must not target the first flush's directory,
/// whose files `write_partition` would rewrite in place.
#[test]
fn identical_span_and_lsn_does_not_reuse_a_live_directory() {
    let dir = tempfile::tempdir().expect("tempdir");

    let first = unique_partition_name(dir.path(), 100, 100, 42).expect("name");
    std::fs::create_dir_all(dir.path().join(&first)).expect("mkdir");

    let second = unique_partition_name(dir.path(), 100, 100, 42).expect("name");
    assert_ne!(first, second);
    std::fs::create_dir_all(dir.path().join(&second)).expect("mkdir");

    let third = unique_partition_name(dir.path(), 100, 100, 42).expect("name");
    assert_ne!(third, first);
    assert_ne!(third, second);
}

#[test]
fn a_different_lsn_alone_separates_the_span() {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = unique_partition_name(dir.path(), 100, 100, 42).expect("name");
    std::fs::create_dir_all(dir.path().join(&first)).expect("mkdir");
    let second = unique_partition_name(dir.path(), 100, 100, 43).expect("name");
    assert_ne!(first, second);
    // The LSN alone separated them, so no probe suffix was appended.
    assert_eq!(second, format!("ts-100_100-{:016x}", 43u64));
}
