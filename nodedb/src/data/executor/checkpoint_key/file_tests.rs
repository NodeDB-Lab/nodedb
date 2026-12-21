use super::super::key::CheckpointEngine;
use super::*;

fn key(coll: &str) -> CheckpointKey {
    CheckpointKey::new(CheckpointEngine::Crdt, 0, 1, vec![coll.to_string()])
}

#[test]
fn write_then_read_roundtrips() {
    let dir = tempfile::tempdir().expect("tempdir");
    let k = key(&"c".repeat(255));
    let path = write_keyed_checkpoint(dir.path(), &k, b"payload").expect("write");
    assert_eq!(path, dir.path().join(k.file_name()));
    let (stored, payload) = read_keyed_checkpoint(&path).expect("read");
    assert_eq!(stored, k);
    assert_eq!(payload, b"payload");
    assert_eq!(read_checkpoint_key(&path).expect("key"), k);
    assert_eq!(
        read_keyed_checkpoint_expecting(&path, &k).expect("expected"),
        b"payload"
    );
}

/// A file moved under another key's name is refused, naming the stored
/// key and both stems.
#[test]
fn renamed_file_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let written = write_keyed_checkpoint(dir.path(), &key("orders"), b"x").expect("write");
    let moved = dir.path().join(key("users").file_name());
    std::fs::rename(&written, &moved).expect("rename");
    let err = read_keyed_checkpoint(&moved).expect_err("must refuse");
    assert!(
        matches!(err, CheckpointDecodeError::KeyNameMismatch { .. }),
        "{err}"
    );
    let text = err.to_string();
    assert!(
        text.contains("orders") && text.contains(&key("users").file_stem()),
        "{text}"
    );
    assert!(read_checkpoint_key(&moved).is_err());
}

#[test]
fn unexpected_key_is_refused_naming_both_keys() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write_keyed_checkpoint(dir.path(), &key("orders"), b"x").expect("write");
    let err = read_keyed_checkpoint_expecting(&path, &key("users")).expect_err("must refuse");
    let text = err.to_string();
    assert!(text.contains("orders") && text.contains("users"), "{text}");
}

/// A readable file holding another key at the target name is a collision:
/// the write fails and the existing file survives.
#[test]
fn collision_fails_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = key("users");
    let other = write_keyed_checkpoint(dir.path(), &key("orders"), b"keep").expect("write");
    std::fs::rename(&other, dir.path().join(target.file_name())).expect("rename");
    let err = write_keyed_checkpoint(dir.path(), &target, b"new").expect_err("collision");
    let text = err.to_string();
    assert!(text.contains("orders") && text.contains("users"), "{text}");
    assert_eq!(
        nodedb_wal::segment::read_checkpoint_keyed(&dir.path().join(target.file_name()))
            .expect("read")
            .payload,
        b"keep"
    );
}

#[test]
fn unreadable_debris_is_replaced() {
    let dir = tempfile::tempdir().expect("tempdir");
    let k = key("orders");
    std::fs::write(dir.path().join(k.file_name()), b"garbage").expect("debris");
    let path = write_keyed_checkpoint(dir.path(), &k, b"x").expect("write");
    assert_eq!(read_keyed_checkpoint(&path).expect("read").1, b"x");
}

#[test]
fn custom_extension_shares_the_stem() {
    let dir = tempfile::tempdir().expect("tempdir");
    let k = key("orders");
    let path = write_keyed_checkpoint_as(dir.path(), &k, "docmap", b"m").expect("write");
    assert_eq!(path, dir.path().join(format!("{}.docmap", k.file_stem())));
    assert!(!is_keyed_checkpoint_path(&path));
    assert_eq!(
        read_keyed_checkpoint_expecting(&path, &k).expect("read"),
        b"m"
    );
}
