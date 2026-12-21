use super::*;

/// `vector_ckpt_dir` must isolate cores sharing one `data_dir` — without the
/// per-core subdir every core loads every other core's indexes.
#[test]
fn per_core_dirs_are_distinct() {
    let base = std::path::Path::new("/data");
    let d0 = vector_ckpt_dir(base, 0);
    let d1 = vector_ckpt_dir(base, 1);
    assert_ne!(d0, d1, "different cores must get different checkpoint dirs");
    assert!(d0.to_str().expect("utf8 path").contains("core-0"));
    assert!(d1.to_str().expect("utf8 path").contains("core-1"));
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/vector-ckpt/core-0");
    assert_ne!(vector_ckpt_gen_dir(base, 0), vector_ckpt_gen_dir(base, 1));
}

#[test]
fn key_roundtrips_through_map_key() {
    for coll_key in ["docs", "docs:emb", "2/docs", "a-tenant-b", "-key-"] {
        let key = vector_ckpt_key(3, 9, coll_key);
        let (db, tid, parsed) = vector_map_key(&key).expect("vector key");
        assert_eq!(db, DatabaseId::new(3));
        assert_eq!(tid, TenantId::new(9));
        assert_eq!(parsed, coll_key);
    }
}

/// A 255-byte collection with a 200-byte field still gets a short name.
#[test]
fn long_names_get_a_short_file_name() {
    let coll_key = format!("{}:{}", "c".repeat(255), "f".repeat(200));
    let name = vector_ckpt_key(0, 1, &coll_key).file_name();
    assert!(name.len() < 64, "{name}");
    assert!(nodedb_types::is_plain_path_component(&name));
}

#[test]
fn non_vector_key_is_none() {
    let key = CheckpointKey::new(CheckpointEngine::Crdt, 0, 1, vec!["docs".into()]);
    assert!(vector_map_key(&key).is_none());
}

/// A named-field key keeps its `:` in the collection remainder — the parse
/// splits only the first two components.
#[test]
fn field_qualified_key_keeps_its_remainder() {
    let (_, _, coll) = parse_build_key("0:1:docs:emb").expect("must parse");
    assert_eq!(coll, "docs:emb");
}

#[test]
fn non_numeric_key_is_none() {
    assert!(parse_build_key("a:b:c").is_none());
    assert!(parse_build_key("0:1").is_none());
}
