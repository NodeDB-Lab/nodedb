use super::*;

fn id(name: &str) -> ArrayId {
    ArrayId::in_database(TenantId::new(3), DatabaseId::new(9), name)
}

#[test]
fn key_roundtrips() {
    let long = "n".repeat(1000);
    for name in ["a", "", "x/y", long.as_str()] {
        assert_eq!(decode_key(&encode_key(&id(name))), Some(id(name)));
    }
    assert_eq!(decode_key(&[0u8; 15]), None);
}

/// The directory and tombstone names stay short whatever the array is
/// named.
#[test]
fn long_names_get_fixed_length_dirs() {
    let dir = array_dir(Path::new("/r"), &id(&"n".repeat(1000)));
    let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    assert_eq!(name.len(), 32);
    let tomb = drop_tombstone_dir(&dir);
    let tomb_name = tomb
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    assert_eq!(tomb_name.len(), 32 + ".".len() + ".drop-pending".len());
}

#[test]
fn distinct_ids_get_distinct_dirs() {
    let root = Path::new("/r");
    assert_ne!(array_dir(root, &id("a")), array_dir(root, &id("b")));
    let other_db = ArrayId::in_database(TenantId::new(3), DatabaseId::new(10), "a");
    assert_ne!(array_dir(root, &id("a")), array_dir(root, &other_db));
}

#[test]
fn bind_writes_then_checks_the_key() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("store");
    bind_array_dir(&dir, &id("a")).expect("bind fresh");
    assert_eq!(read_dir_key(&dir).expect("read"), Some(id("a")));
    bind_array_dir(&dir, &id("a")).expect("rebind same");
    let err = bind_array_dir(&dir, &id("b")).expect_err("another id is refused");
    let text = err.to_string();
    assert!(text.contains("\"a\"") && text.contains("\"b\""), "{text}");
    assert!(check_dir_key(&dir, &id("b")).is_err());
    check_dir_key(&dir, &id("a")).expect("same id passes");
}

/// A 1000-byte array name flushes and reopens across a restart.
#[test]
fn long_array_name_roundtrips_across_restart() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{put_one_in, schema};
    use crate::types::replay_stamp::ReplayStamp;

    let tmp = tempfile::tempdir().expect("tempdir");
    let long = id(&"n".repeat(1000));
    {
        let mut e =
            ArrayEngine::new(ArrayEngineConfig::new(tmp.path().to_path_buf())).expect("engine");
        e.open_array(long.clone(), schema(), 0xBEEF).expect("open");
        put_one_in(&mut e, &long, 1, 1, 7, 1);
        e.flush(&long, ReplayStamp::through(2)).expect("flush");
    }
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(tmp.path().to_path_buf())).expect("engine");
    e.open_array(long.clone(), schema(), 0xBEEF)
        .expect("reopen");
    assert_eq!(e.store(&long).expect("store").manifest().segments.len(), 1);
    assert_eq!(
        read_dir_key(&array_dir(tmp.path(), &long)).expect("key"),
        Some(long)
    );
}

/// A staged drop of a long-named array leaves a tombstone holding its key,
/// and the purge removes it. A tombstone holding another array's key is
/// refused and kept.
#[test]
fn drop_pending_cleanup_checks_the_key() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::schema;

    let tmp = tempfile::tempdir().expect("tempdir");
    let long = id(&"n".repeat(1000));
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(tmp.path().to_path_buf())).expect("engine");
    e.open_array(long.clone(), schema(), 0xBEEF).expect("open");
    e.stage_drop_array(&long).expect("stage drop");
    let tombstone = drop_tombstone_dir(&array_dir(tmp.path(), &long));
    assert_eq!(read_dir_key(&tombstone).expect("key"), Some(long.clone()));
    e.purge_drop_array(&long).expect("purge");
    assert!(!tombstone.exists());

    // A tombstone at this array's name that holds another array's key.
    let other = id("other");
    e.open_array(other.clone(), schema(), 0xBEEF)
        .expect("open other");
    e.stage_drop_array(&other).expect("stage other");
    let other_tomb = drop_tombstone_dir(&array_dir(tmp.path(), &other));
    std::fs::rename(&other_tomb, &tombstone).expect("move tombstone");
    assert!(e.purge_drop_array(&long).is_err());
    assert!(tombstone.exists());
}
