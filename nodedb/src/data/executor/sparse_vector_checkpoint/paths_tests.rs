use super::*;

/// `sparse_vector_ckpt_dir` must isolate cores sharing one `data_dir` —
/// without the per-core subdir they race-overwrite each other's checkpoints.
#[test]
fn per_core_dirs_are_distinct() {
    let base = std::path::Path::new("/data");
    let d0 = sparse_vector_ckpt_dir(base, 0);
    let d1 = sparse_vector_ckpt_dir(base, 1);
    assert_ne!(d0, d1);
    assert!(d0.to_str().expect("utf8 path").contains("core-0"));
    assert!(d1.to_str().expect("utf8 path").contains("core-1"));
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/sparse-vector-ckpt/core-0");
    assert_ne!(
        sparse_vector_ckpt_gen_dir(base, 0),
        sparse_vector_ckpt_gen_dir(base, 1)
    );
}

#[test]
fn key_roundtrips_through_map_key() {
    let key = sparse_vector_ckpt_key(7, 42, "my_docs", "title_field");
    let parsed = sparse_vector_map_key(&key).expect("sparse key");
    assert_eq!(parsed.0, DatabaseId::new(7));
    assert_eq!(parsed.1, TenantId::new(42));
    assert_eq!(parsed.2, "my_docs");
    assert_eq!(parsed.3, "title_field");
}

#[test]
fn max_length_names_fit() {
    let name = sparse_vector_ckpt_key(0, 1, &"c".repeat(255), &"f".repeat(200)).file_name();
    assert!(name.len() < 64, "{name}");
}

#[test]
fn non_sparse_key_is_none() {
    let key = CheckpointKey::new(
        CheckpointEngine::Spatial,
        0,
        1,
        vec!["a".into(), "b".into()],
    );
    assert!(sparse_vector_map_key(&key).is_none());
}
