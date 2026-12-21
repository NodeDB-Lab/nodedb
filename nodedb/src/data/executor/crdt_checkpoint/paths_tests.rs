use super::*;

#[test]
fn key_roundtrips_through_map_key() {
    for coll in ["orders", "2/orders", "a-coll-b", "weird:name", "-coll-"] {
        let (database_id, tid, parsed) =
            crdt_map_key(&crdt_ckpt_key(3, 7, coll)).expect("crdt key");
        assert_eq!(database_id, 3);
        assert_eq!(tid, 7);
        assert_eq!(parsed, coll);
    }
}

/// A collection whose name merely starts with the target's bytes gets a
/// distinct file name.
#[test]
fn longer_collection_name_gets_a_distinct_name() {
    assert_ne!(
        crdt_ckpt_key(0, 1, "orders").file_name(),
        crdt_ckpt_key(0, 1, "orders_archive").file_name()
    );
}

#[test]
fn max_length_collection_name_fits() {
    let name = crdt_ckpt_key(0, 1, &"c".repeat(255)).file_name();
    assert!(name.len() < 64, "{name}");
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/crdt-ckpt/core-0");
    assert_ne!(crdt_ckpt_gen_dir(base, 0), crdt_ckpt_gen_dir(base, 1));
}
