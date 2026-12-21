use super::*;

fn expect_config_err(res: crate::Result<()>) -> String {
    match res {
        Err(crate::Error::Config { detail }) => detail,
        other => panic!("expected Error::Config, got {other:?}"),
    }
}

#[test]
fn fresh_data_dir_with_diagnostics_records_and_accepts_reboot() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("node");
    std::fs::create_dir_all(data_dir.join("diagnostics")).unwrap();

    check_or_record_data_plane_cores(&data_dir, 4).unwrap();
    let marker = data_dir.join(DATA_PLANE_CORES_FILE);
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");

    check_or_record_data_plane_cores(&data_dir, 4).unwrap();
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");
}

#[test]
fn mismatched_reboot_refuses_without_modifying_marker() {
    for (persisted, configured) in [(4, 2), (2, 4)] {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join(DATA_PLANE_CORES_FILE);
        check_or_record_data_plane_cores(dir.path(), persisted).unwrap();

        let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), configured));
        assert!(
            msg.contains(&marker.display().to_string()),
            "missing path in: {msg}"
        );
        assert!(
            msg.contains(&persisted.to_string()),
            "missing persisted count in: {msg}"
        );
        assert!(
            msg.contains(&configured.to_string()),
            "missing configured count in: {msg}"
        );
        assert!(
            msg.contains("server.data_plane_cores") && msg.contains("NODEDB_DATA_PLANE_CORES"),
            "missing config keys in: {msg}"
        );
        assert_eq!(
            std::fs::read_to_string(&marker).unwrap(),
            format!("{persisted}\n"),
            "marker must not be overwritten"
        );
    }
}

#[test]
fn corrupt_empty_zero_and_garbage_markers_refuse_without_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join(DATA_PLANE_CORES_FILE);

    for bad in [
        b"".as_slice(),
        b"\n",
        b"0\n",
        b"00\n",
        b"abc\n",
        b"4abc\n",
        b"+4\n",
        b"-4\n",
        b" 4\n",
        b"4 \n",
        b"4\n\n",
        &[0xFF, 0xFE, b'\n'],
    ] {
        std::fs::write(&marker, bad).unwrap();
        let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 4));
        assert!(
            msg.contains(&marker.display().to_string()),
            "missing path in: {msg}"
        );
        assert!(msg.contains('4'), "missing configured count in: {msg}");
        assert!(
            msg.contains("server.data_plane_cores") && msg.contains("NODEDB_DATA_PLANE_CORES"),
            "missing config keys in: {msg}"
        );
        assert_eq!(
            std::fs::read(&marker).unwrap(),
            bad,
            "corrupt marker must not be overwritten"
        );
    }
}

#[test]
fn legacy_sparse_cores_backfill_on_match_and_refuse_on_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = dir.path().join("sparse");
    std::fs::create_dir_all(&sparse).unwrap();
    for id in 0..4 {
        std::fs::write(sparse.join(format!("core-{id}.redb")), b"").unwrap();
    }

    let marker = dir.path().join(DATA_PLANE_CORES_FILE);
    let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 2));
    assert!(msg.contains('4'), "missing detected count in: {msg}");
    assert!(msg.contains('2'), "missing configured count in: {msg}");
    assert!(!marker.exists(), "mismatch must not write marker");

    check_or_record_data_plane_cores(dir.path(), 4).unwrap();
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "4\n");
}

#[test]
fn non_contiguous_legacy_sparse_cores_refuse() {
    let dir = tempfile::tempdir().unwrap();
    let sparse = dir.path().join("sparse");
    std::fs::create_dir_all(&sparse).unwrap();
    std::fs::write(sparse.join("core-0.redb"), b"").unwrap();
    std::fs::write(sparse.join("core-2.redb"), b"").unwrap();

    let msg = expect_config_err(check_or_record_data_plane_cores(dir.path(), 2));
    assert!(
        msg.contains("non-contiguous"),
        "expected non-contiguous error, got: {msg}"
    );
    assert!(!dir.path().join(DATA_PLANE_CORES_FILE).exists());
}

#[test]
fn zero_configured_cores_refuses() {
    let dir = tempfile::tempdir().unwrap();
    expect_config_err(check_or_record_data_plane_cores(dir.path(), 0));
    expect_config_err(write_data_plane_cores_marker(dir.path(), 0));
    assert!(!dir.path().join(DATA_PLANE_CORES_FILE).exists());
}
