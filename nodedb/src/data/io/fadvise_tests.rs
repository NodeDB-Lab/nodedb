use super::*;
use std::io::Write;

#[test]
fn advise_willneed_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.col");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(&[0u8; 8192]).unwrap();
    }
    let len = advise_willneed(&path).unwrap();
    assert_eq!(len, 8192);
}

#[test]
fn advise_willneed_missing_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing.col");
    assert!(advise_willneed(&path).is_err());
}

#[test]
fn advise_dontneed_existing_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.col");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(&[0u8; 4096]).unwrap();
    }
    advise_dontneed(&path).unwrap();
}

#[test]
fn prefetch_partition_columns_best_effort() {
    let dir = tempfile::tempdir().unwrap();
    // Create some column files.
    for name in &["timestamp", "value", "qtype"] {
        let path = dir.path().join(column_file_name(name));
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(&[0u8; 4096]).unwrap();
    }
    // schema.json and partition.meta also prefetched.
    std::fs::write(dir.path().join("schema.json"), b"{}").unwrap();
    std::fs::write(dir.path().join("partition.meta"), b"{}").unwrap();

    let cols = vec![
        "timestamp".to_string(),
        "value".to_string(),
        "qtype".to_string(),
        "missing_col".to_string(), // should not panic
    ];
    prefetch_partition_columns(dir.path(), &cols);
    release_partition_columns(dir.path(), &cols);
}

#[test]
fn empty_file_no_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.col");
    std::fs::File::create(&path).unwrap();
    let len = advise_willneed(&path).unwrap();
    assert_eq!(len, 0);
    advise_dontneed(&path).unwrap();
}
