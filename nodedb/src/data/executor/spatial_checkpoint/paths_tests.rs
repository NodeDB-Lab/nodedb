use super::*;

#[test]
fn key_roundtrips_through_map_key() {
    let key = spatial_ckpt_key(7, 42, "my_places", "geo_field");
    let parsed = spatial_map_key(&key).expect("spatial key");
    assert_eq!(parsed.0, DatabaseId::new(7));
    assert_eq!(parsed.1, TenantId::new(42));
    assert_eq!(parsed.2, "my_places");
    assert_eq!(parsed.3, "geo_field");
}

/// Collection and field are separate key parts, so moving bytes between
/// them names a different file.
#[test]
fn part_boundary_is_part_of_the_name() {
    assert_ne!(
        spatial_ckpt_key(0, 1, "a_b", "c").file_name(),
        spatial_ckpt_key(0, 1, "a", "b_c").file_name()
    );
}

#[test]
fn max_length_names_fit() {
    let name = spatial_ckpt_key(0, 1, &"c".repeat(255), &"f".repeat(200)).file_name();
    assert!(name.len() < 64, "{name}");
}

#[test]
fn generation_dirs_are_distinct() {
    let base = std::path::Path::new("/data/spatial-ckpt/core-0");
    assert_ne!(spatial_ckpt_gen_dir(base, 0), spatial_ckpt_gen_dir(base, 1));
}
