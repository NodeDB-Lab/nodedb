use super::*;

#[test]
fn roots_match_the_paths_the_engines_open() {
    let dir = Path::new("/data");
    assert_eq!(
        dir.join(component_root(SnapshotComponent::Sparse, 3)),
        sparse_store_path(dir, 3)
    );
    assert_eq!(
        dir.join(component_root(SnapshotComponent::Kv, 3)),
        super::super::super::kv_checkpoint::kv_ckpt_dir(dir, 3)
    );
    assert_eq!(
        dir.join(component_root(SnapshotComponent::Array, 3)),
        array_root(dir, 3)
    );
    assert_eq!(
        component_root(SnapshotComponent::SystemCatalog, 3),
        PathBuf::from("system.redb")
    );
}

#[test]
fn a_file_inside_its_root_is_accepted() {
    assert!(check_restore_path(SnapshotComponent::Sparse, Some(1), "sparse/core-1.redb").is_ok());
    assert!(check_restore_path(SnapshotComponent::Kv, Some(1), "kv-ckpt/core-1/MANIFEST").is_ok());
    assert!(
        check_restore_path(
            SnapshotComponent::Timeseries,
            Some(0),
            "ts/0/1/metrics/p-1/partition.meta"
        )
        .is_ok()
    );
    assert!(check_restore_path(SnapshotComponent::SystemCatalog, None, "system.redb").is_ok());
    assert!(
        check_restore_path(
            SnapshotComponent::EventPlane,
            None,
            "event_plane/mv_state.redb"
        )
        .is_ok()
    );
    assert!(
        check_restore_path(SnapshotComponent::ArraySync, None, "array_sync/op_log.redb").is_ok()
    );
    assert!(
        check_restore_path(
            SnapshotComponent::WalKeys,
            None,
            "wal/crdt_signing_root.enc"
        )
        .is_ok()
    );
}

#[test]
fn a_file_outside_its_root_is_refused() {
    for (component, core, path) in [
        (SnapshotComponent::Sparse, Some(1), "sparse/core-0.redb"),
        (SnapshotComponent::Kv, Some(1), "kv-ckpt/core-0/MANIFEST"),
        (SnapshotComponent::Kv, Some(1), "kv-ckpt/core-1"),
        (
            SnapshotComponent::Kv,
            Some(1),
            "kv-ckpt/core-1/../../system.redb",
        ),
        (SnapshotComponent::Kv, Some(1), "/kv-ckpt/core-1/MANIFEST"),
        (SnapshotComponent::Kv, Some(1), "kv-ckpt//core-1/MANIFEST"),
        (SnapshotComponent::Timeseries, Some(0), "ts/0/1/metrics"),
        (SnapshotComponent::SystemCatalog, Some(0), "system.redb"),
        (SnapshotComponent::Sparse, None, "sparse/core-0.redb"),
        (SnapshotComponent::SystemCatalog, None, "wal/wal-1.seg"),
        (SnapshotComponent::EventPlane, None, "event_plane/a/b.redb"),
        (
            SnapshotComponent::EventPlane,
            Some(0),
            "event_plane/mv_state.redb",
        ),
        (
            SnapshotComponent::ArraySync,
            None,
            "event_plane/op_log.redb",
        ),
        (
            SnapshotComponent::WalKeys,
            None,
            "wal/wal-00000000000000000001.seg",
        ),
        (
            SnapshotComponent::WalKeys,
            Some(0),
            "wal/crdt_signing_root.enc",
        ),
    ] {
        assert!(
            check_restore_path(component, core, path).is_err(),
            "{component:?} {core:?} {path} must be refused"
        );
    }
}
