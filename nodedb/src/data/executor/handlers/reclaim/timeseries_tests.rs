use super::*;
use tempfile::TempDir;

#[test]
fn removes_partition_dir_and_tallies_bytes() {
    let tmp = TempDir::new().unwrap();
    let base = tmp.path();
    let coll_dir = ts_collection_dir(base, 0, 1, "metrics");
    std::fs::create_dir_all(coll_dir.join("p-001")).unwrap();
    std::fs::write(coll_dir.join("p-001").join("data.bin"), b"abcd").unwrap();
    std::fs::write(coll_dir.join("p-001").join("meta.bin"), b"ef").unwrap();
    std::fs::create_dir_all(coll_dir.join("p-002")).unwrap();
    std::fs::write(coll_dir.join("p-002").join("data.bin"), b"g").unwrap();

    // Different collection — must not be touched.
    let other = ts_collection_dir(base, 0, 1, "events");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("x.bin"), b"keep").unwrap();

    let stats = reclaim_timeseries_partitions(base, 0, 1, "metrics").unwrap();
    assert_eq!(stats.files_unlinked, 3);
    assert_eq!(stats.bytes_freed, 4 + 2 + 1);
    assert!(!ts_collection_dir(base, 0, 1, "metrics").exists());
    assert!(other.join("x.bin").exists());
}

#[test]
fn missing_dir_is_noop() {
    let tmp = TempDir::new().unwrap();
    let s = reclaim_timeseries_partitions(tmp.path(), 0, 1, "nope").unwrap();
    assert_eq!(s.files_unlinked, 0);
}
