use super::*;

/// `sync_hwm_ckpt_dir` must isolate cores sharing one `data_dir` — without
/// the per-core subdir a core would restore another core's gate, admitting
/// or rejecting frames against a high-watermark that was never its own.
#[test]
fn per_core_dirs_are_distinct() {
    let base = std::path::Path::new("/data");
    let d0 = sync_hwm_ckpt_dir(base, 0);
    let d1 = sync_hwm_ckpt_dir(base, 1);
    assert_ne!(d0, d1);
    assert!(d0.to_str().expect("utf8 path").contains("core-0"));
    assert!(d1.to_str().expect("utf8 path").contains("core-1"));
}

#[test]
fn state_path_lives_under_the_core_dir() {
    let dir = sync_hwm_ckpt_dir(std::path::Path::new("/data"), 3);
    assert_eq!(
        sync_hwm_ckpt_state_path(&dir),
        dir.join(SYNC_HWM_CKPT_STATE)
    );
}
