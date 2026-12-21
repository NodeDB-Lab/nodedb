use super::*;

#[test]
fn the_tls_directory_survives_a_failed_restore() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("data");
    std::fs::create_dir_all(data_dir.join(TLS_SUBDIR)).unwrap();
    std::fs::write(data_dir.join(TLS_SUBDIR).join("node.crt"), b"cert").unwrap();

    let parked = TlsParking::park(&data_dir).unwrap();
    assert!(!data_dir.join(TLS_SUBDIR).exists());
    assert!(
        matches!(TlsParking::park(&data_dir), Err(RestoreError::Usage { .. })),
        "a second restore refuses while the TLS directory is moved aside"
    );
    std::fs::write(data_dir.join("system.redb"), b"partial").unwrap();
    let error = parked.restore_after(RestoreError::Usage {
        detail: "failed".into(),
    });
    assert!(matches!(error, RestoreError::Usage { .. }));

    let error = clear_keeping_tls(&data_dir, error);
    assert!(matches!(error, RestoreError::Usage { .. }));
    assert!(!data_dir.join("system.redb").exists());
    assert_eq!(
        std::fs::read(data_dir.join(TLS_SUBDIR).join("node.crt")).unwrap(),
        b"cert"
    );
}

#[test]
fn the_sequencer_log_opens_at_its_epoch_floor() {
    let dir = tempfile::tempdir().unwrap();
    let fence = 1 << 40;
    start_group(
        dir.path(),
        &GroupPlace {
            group_id: SEQUENCER_GROUP_ID,
            index: 30,
            next_epoch: 12,
            epoch_system_ms: 1_900_000_000_000,
        },
        fence,
    )
    .unwrap();
    start_group(
        dir.path(),
        &GroupPlace {
            group_id: 4,
            index: 17,
            next_epoch: 0,
            epoch_system_ms: 0,
        },
        fence,
    )
    .unwrap();

    use nodedb_raft::storage::LogStorage;
    let sequencer = nodedb_cluster::raft_storage::RedbLogStorage::open(&group_log_path(
        dir.path(),
        SEQUENCER_GROUP_ID,
    ))
    .unwrap();
    assert_eq!(sequencer.snapshot_metadata(), (30, fence));
    let entries = sequencer.load_entries_after(30).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].index, 31);
    assert!(matches!(
        zerompk::from_msgpack::<SequencerEntry>(&entries[0].data).unwrap(),
        SequencerEntry::EpochFloor {
            next_epoch: 12,
            epoch_system_ms: 1_900_000_000_000,
        }
    ));

    let data =
        nodedb_cluster::raft_storage::RedbLogStorage::open(&group_log_path(dir.path(), 4)).unwrap();
    assert_eq!(data.snapshot_metadata(), (17, fence));
    assert!(data.load_entries_after(17).unwrap().is_empty());
    assert_eq!(data.load_applied_index().unwrap(), 17);
}
