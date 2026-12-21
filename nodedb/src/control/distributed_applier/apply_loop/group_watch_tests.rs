use super::*;
use crate::control::pitr::restore_point::RecordedCut;

#[test]
fn an_entry_after_a_cut_records_above_the_cut() {
    let mut watch = GroupWatch::default();
    assert_eq!(watch.commit_hlc(1, 4, 50), 50);
    watch.raise_cut(1, 5, 100);
    assert_eq!(watch.commit_hlc(1, 6, 50), 101);
    assert_eq!(watch.commit_hlc(1, 6, 200), 200);
    assert_eq!(
        watch.commit_hlc(1, 5, 50),
        50,
        "the barrier's own place is below it"
    );
    assert_eq!(watch.commit_hlc(2, 6, 50), 50, "a cut binds only its group");
    assert_eq!(
        watch.commit_hlc(1, 6, 0),
        0,
        "an unstamped entry stamps its own append"
    );
}

fn watch_of(cuts: &[RecordedCut]) -> GroupWatch {
    let recorded = RecordedCuts::new();
    recorded.record(cuts);
    GroupWatch::with_cuts(Arc::new(recorded))
}

/// A snapshot install carries a barrier the follower never applied. The
/// follower's next entries record above it, as the leader's do.
#[test]
fn an_installed_floor_binds_like_an_applied_one() {
    let mut leader = GroupWatch::default();
    leader.note_apply(1, 10);
    leader.raise_cut(1, 10, 100);

    let recorded = Arc::new(RecordedCuts::new());
    let mut follower = GroupWatch::with_cuts(Arc::clone(&recorded));
    assert_eq!(follower.commit_hlc(1, 11, 50), 50, "nothing installed yet");
    recorded.replace_group(
        1,
        &[RecordedCut {
            group_id: 1,
            barrier_index: 10,
            hlc: 100,
        }],
    );
    // Read before the entry's apply notes it, as the pipeline stamps it.
    assert_eq!(follower.commit_hlc(1, 11, 50), leader.commit_hlc(1, 11, 50));
    follower.note_apply(1, 11);
    leader.note_apply(1, 11);
    assert_eq!(follower.commit_hlc(1, 11, 50), 101);
    assert_eq!(
        follower.commit_hlc(1, 12, 300),
        leader.commit_hlc(1, 12, 300)
    );
}

#[test]
fn an_entry_applied_again_after_a_restart_records_as_before() {
    let cuts = [
        RecordedCut {
            group_id: 1,
            barrier_index: 10,
            hlc: 100,
        },
        RecordedCut {
            group_id: 1,
            barrier_index: 20,
            hlc: 200,
        },
    ];
    let mut watch = watch_of(&cuts);
    // Delivery resumes between the two barriers.
    watch.note_apply(1, 15);
    assert_eq!(watch.commit_hlc(1, 15, 50), 101);
    watch.note_apply(1, 25);
    assert_eq!(watch.commit_hlc(1, 25, 50), 201);
    // Folding kept the highest floor below the applied index.
    assert_eq!(watch.cut_floors[&1].len(), 1);
}

/// A checkpoint truncates the WAL past the barrier's record, the node
/// restarts, and the floor still binds the entries after the barrier.
#[test]
fn a_floor_outlives_the_wal_record_of_its_barrier() {
    use crate::control::pitr::restore_point::load_recorded_cuts;
    use crate::control::security::catalog::SystemCatalog;
    use crate::control::security::catalog::cut_floors::StoredBarrier;
    use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
    use crate::wal::WalManager;
    use crate::wal::manager::NO_APPLY_KEY;
    use nodedb_wal::record::{RecordType, RestorePointPayload};

    let dir = tempfile::tempdir().unwrap();
    let catalog_path = dir.path().join("system.redb");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).unwrap();
    {
        // The barrier at index 10 of group 1 applies with watermark 100.
        let catalog = SystemCatalog::open(&catalog_path).unwrap();
        wal.appender(NO_APPLY_KEY)
            .append_restore_point(&RestorePointPayload {
                id: 9,
                hlc: 100,
                group_id: 1,
                applied_index: 10,
                term: 1,
                next_epoch: 0,
                epoch_system_ms: 0,
                vshards: vec![3],
            })
            .unwrap();
        catalog
            .put_cut_floor(
                1,
                StoredBarrier {
                    index: 10,
                    watermark: 100,
                },
                0,
            )
            .unwrap();
    }
    wal.seal_active_segment().unwrap();
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(3),
            DatabaseId::DEFAULT,
            b"row",
        )
        .unwrap();
    wal.sync().unwrap();
    wal.truncate_before(Lsn::new(wal.next_lsn().as_u64()))
        .unwrap();
    let barrier_left = wal.replay().unwrap().iter().any(|record| {
        RecordType::from_raw(record.logical_record_type()) == Some(RecordType::RestorePoint)
    });
    assert!(
        !barrier_left,
        "the checkpoint truncated the barrier's record"
    );

    // The restart reads the floors back from the catalog.
    let catalog = SystemCatalog::open(&catalog_path).unwrap();
    let mut watch = watch_of(&load_recorded_cuts(&catalog).unwrap());
    watch.note_apply(1, 11);
    assert_eq!(watch.commit_hlc(1, 11, 50), 101);
}

#[test]
fn a_second_apply_of_an_index_is_counted() {
    let before = crate::diag::raft_entries_reapplied();
    let mut watch = GroupWatch::default();
    watch.note_apply(3, 5);
    watch.note_apply(3, 6);
    watch.note_apply(3, 6);
    assert!(crate::diag::raft_entries_reapplied() > before);
}
