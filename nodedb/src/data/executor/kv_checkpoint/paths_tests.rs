use super::*;

/// `kv_ckpt_dir` must isolate cores sharing one `data_dir` — without the
/// per-core subdir they race-overwrite each other's checkpoints.
#[test]
fn per_core_dirs_are_distinct() {
    let base = std::path::Path::new("/data");
    let d0 = kv_ckpt_dir(base, 0);
    let d1 = kv_ckpt_dir(base, 1);
    assert_ne!(d0, d1);
    assert!(d0.to_str().expect("utf8 path").contains("core-0"));
    assert!(d1.to_str().expect("utf8 path").contains("core-1"));
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/kv-ckpt/core-0");
    assert_ne!(kv_ckpt_gen_dir(base, 0), kv_ckpt_gen_dir(base, 1));
}

#[test]
fn key_roundtrips_through_map_key() {
    for coll in ["users", "2/orders", "a-coll-b", "weird:name", "-coll-"] {
        let (tid, parsed) = kv_map_key(&kv_ckpt_key(42, coll)).expect("kv key");
        assert_eq!(tid, 42);
        assert_eq!(parsed, coll);
    }
}

#[test]
fn max_length_collection_name_fits() {
    let name = kv_ckpt_key(1, &"c".repeat(255)).file_name();
    assert!(name.len() < 64, "{name}");
}

#[test]
fn non_kv_key_is_none() {
    let key = CheckpointKey::new(CheckpointEngine::Crdt, 0, 1, vec!["users".into()]);
    assert!(kv_map_key(&key).is_none());
}
