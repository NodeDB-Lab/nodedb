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

/// A node whose base already holds its last kept write replays no WAL. The
/// batches the metadata log reserved are added to the base's own mark there
/// too, so every node restores the same mark.
#[tokio::test]
async fn a_restore_with_no_wal_counts_each_surrogate_reservation_once() {
    use super::super::metadata::{MetadataTail, SurrogateLog, SurrogateStep};
    use crate::ctl::restore::plan::RestorePlan;
    use crate::ctl::restore::plan::tests::{INC, NODE, env, life_with_base};
    use crate::data::snapshot::{SnapshotComponent, SnapshotFile};

    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    let cluster = dir.path().join("cluster-base.redb");
    ClusterCatalog::open(&cluster)
        .unwrap()
        .save_routing(&nodedb_cluster::RoutingTable::uniform(1, &[NODE], 1))
        .unwrap();
    let cluster = SnapshotFile {
        component: SnapshotComponent::ClusterCatalog,
        path: CLUSTER_CATALOG_FILE.into(),
        bytes: std::fs::read(&cluster).unwrap(),
    };
    let life = life_with_base(&env, dir.path(), 1_000, vec![cluster]).await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let plan = ClusterRestorePlan {
        restore_point: 6,
        watermark: 1_000,
        wal: RestorePlan {
            node_id: NODE,
            incarnation: INC.into(),
            base: life.bases[0].clone(),
            target_lsn: 4,
            requested_us: None,
            target_commit_ns: None,
            segments: Vec::new(),
            cut: None,
            refused: Vec::new(),
            aborts_scanned_through: None,
            surrogate_hwm: Some(50_000),
            metadata: None,
        },
        dropped_below_target: 0,
        groups: Vec::new(),
        metadata: MetadataTail {
            base_index: 4,
            entries: Vec::new(),
        },
        replayed_marks: Default::default(),
        surrogates: SurrogateLog {
            steps: [
                (5, SurrogateStep::Reserve(4_096)),
                (6, SurrogateStep::Raise(50_000)),
            ]
            .into(),
        },
    };

    execute_cluster_plan(&env, &life, &archive, &plan)
        .await
        .unwrap();

    let restored = SystemCatalog::open(&env.data_dir.join(SYSTEM_CATALOG_FILE)).unwrap();
    assert_eq!(restored.get_surrogate_hwm().unwrap(), 50_000);
}
