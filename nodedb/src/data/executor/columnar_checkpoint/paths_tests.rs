use super::*;

/// `columnar_ckpt_dir` must isolate cores sharing one `data_dir` — without
/// the per-core subdir they race-overwrite each other's checkpoints.
#[test]
fn per_core_dirs_are_distinct() {
    let base = std::path::Path::new("/data");
    let d0 = columnar_ckpt_dir(base, 0);
    let d1 = columnar_ckpt_dir(base, 1);
    assert_ne!(d0, d1);
    assert!(d0.to_str().expect("utf8 path").contains("core-0"));
    assert!(d1.to_str().expect("utf8 path").contains("core-1"));
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/columnar-ckpt/core-0");
    assert_ne!(
        columnar_ckpt_gen_dir(base, 0),
        columnar_ckpt_gen_dir(base, 1)
    );
}

#[test]
fn key_roundtrips_through_map_key() {
    for coll in ["events", "2/orders", "a-coll-b", "weird:name", "-coll-"] {
        let (did, tid, parsed) =
            columnar_map_key(&columnar_ckpt_key(7, 42, coll)).expect("columnar key");
        assert_eq!((did, tid), (7, 42));
        assert_eq!(parsed, coll);
    }
}

/// The database id is part of the key, so two databases' same-name
/// collections get distinct files.
#[test]
fn database_id_distinguishes_names() {
    assert_ne!(
        columnar_ckpt_key(1, 42, "events").file_name(),
        columnar_ckpt_key(2, 42, "events").file_name()
    );
}

#[test]
fn max_length_collection_name_fits() {
    let name = columnar_ckpt_key(0, 1, &"c".repeat(255)).file_name();
    assert!(name.len() < 64, "{name}");
}
