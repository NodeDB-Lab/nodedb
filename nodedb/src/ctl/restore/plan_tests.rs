use std::sync::Arc;

use nodedb_wal::crypto::WalEncryptionKey;
use nodedb_wal::record::{
    RecordType, SurrogateAllocPayload, TimeAnchorPayload, WriteAbortedPayload,
};
use nodedb_wal::writer::{WalWriter, WalWriterConfig};
use object_store::ObjectStore;
use object_store::memory::InMemory;

use super::*;
use crate::control::security::catalog::SystemCatalog;
use crate::ctl::restore::execute::{SurrogateMark, execute_plan};
use crate::data::executor::snapshot::layout::SYSTEM_CATALOG_FILE;
use crate::data::snapshot::{CoreSnapshot, NodeSnapshot, SnapshotComponent, SnapshotFile};
use crate::storage::cold::{ColdStorage, ColdStorageConfig};
use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind, SnapshotMeta};
use crate::storage::snapshot_restore::CoverageError;
use crate::storage::snapshot_writer::{CdcParams, create_base_snapshot_with};
use crate::types::Lsn;
use crate::types::replay_stamp::ReplayStamp;

pub(in crate::ctl::restore) const NODE: u64 = 0;
pub(in crate::ctl::restore) const INC: &str = "0123456789abcdef0123456789abcdef";

/// One record of a test segment.
enum Rec {
    Put,
    Anchor(u64),
    Abort(u64),
    /// A `WriteGroup` record with this descriptor and one row.
    Group(crate::wal::WriteGroup),
    /// A `SnapshotInstalled` record.
    Install,
    /// A `SurrogateAlloc` record reserving through this surrogate.
    Alloc(u32),
}

fn key() -> WalEncryptionKey {
    WalEncryptionKey::from_bytes(&[0x3C; 32]).unwrap()
}

pub(in crate::ctl::restore) fn env(dir: &std::path::Path) -> RestoreEnv {
    RestoreEnv {
        data_dir: dir.join("data"),
        node_id: NODE,
        key: key(),
        snapshot_root: Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
        cold: ColdStorage::new(ColdStorageConfig {
            local_dir: Some(dir.join("cold")),
            ..Default::default()
        })
        .unwrap(),
        alignment: 4096,
    }
}

/// Write an encrypted segment starting at `first` and archive it.
async fn archive_segment(env: &RestoreEnv, dir: &std::path::Path, first: u64, recs: &[Rec]) {
    let path = dir.join(format!("seg-{first}"));
    let config = WalWriterConfig {
        use_direct_io: false,
        ..Default::default()
    };
    let mut writer = WalWriter::open_with_start_lsn(&path, config, first).unwrap();
    writer.set_encryption_key(key()).unwrap();
    for rec in recs {
        let (kind, payload) = match rec {
            Rec::Put => (RecordType::Put, b"row".to_vec()),
            Rec::Anchor(ns) => (
                RecordType::TimeAnchor,
                TimeAnchorPayload::new(*ns).to_bytes().to_vec(),
            ),
            Rec::Abort(lsn) => (
                RecordType::WriteAborted,
                WriteAbortedPayload::new(*lsn).to_bytes().to_vec(),
            ),
            Rec::Group(group) => (
                RecordType::WriteGroup,
                crate::wal::WriteGroupRecord {
                    schemas: Vec::new(),
                    group: *group,
                    ops: vec![crate::wal::RedoSubRecord {
                        record_type: RecordType::Put as u32,
                        payload: b"row".to_vec(),
                    }],
                    redo: None,
                }
                .to_bytes()
                .unwrap(),
            ),
            Rec::Install => (RecordType::SnapshotInstalled, 4u64.to_le_bytes().to_vec()),
            Rec::Alloc(hi) => (
                RecordType::SurrogateAlloc,
                SurrogateAllocPayload::new(*hi).to_bytes().to_vec(),
            ),
        };
        writer.append(kind as u32, 1, 0, 0, &payload).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    env.cold
        .upload_wal_segment(&path, NODE, INC, first, &[])
        .await
        .unwrap();
}

fn base(id: u64, begin: u64, applied_high: u64) -> Base {
    Base {
        prefix: format!("snap-{id}"),
        meta: SnapshotMeta {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id: id,
            begin_lsn: Lsn::new(begin),
            end_lsn: Lsn::new(begin),
            applied_high_lsn: Lsn::new(applied_high),
            created_at_us: id,
            created_by: "node-0".into(),
            kind: SnapshotKind::Base,
            parent_id: None,
            data_bytes: 0,
        },
        metadata_applied_index: 0,
        metadata_captured_index: 0,
        metadata_timeline: 0,
    }
}

fn life(bases: Vec<Base>) -> Life {
    Life {
        incarnation: INC.into(),
        store: Arc::new(InMemory::new()),
        bases,
    }
}

const MS: u64 = 1_000_000;

/// LSNs 1..=5 with anchors at 3 (1 ms) and 5 (2 ms), 6..=9 with anchors
/// at 7 (3 ms) and 9 (4 ms), and 10..=12 whose abort marker at 11
/// refuses LSN 7.
async fn three_segments(env: &RestoreEnv, dir: &std::path::Path) {
    use Rec::*;
    archive_segment(env, dir, 1, &[Put, Put, Anchor(MS), Put, Anchor(2 * MS)]).await;
    archive_segment(env, dir, 6, &[Put, Anchor(3 * MS), Put, Anchor(4 * MS)]).await;
    archive_segment(env, dir, 10, &[Put, Abort(7), Anchor(5 * MS)]).await;
}

/// A time target at `ns` nanoseconds since the epoch.
fn time(ns: u64) -> RestoreTarget {
    RestoreTarget::Time {
        input: String::new(),
        micros: ns / 1_000,
    }
}

#[tokio::test]
async fn a_time_target_resolves_from_archived_anchors() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    three_segments(&env, dir.path()).await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    // The newer base replays from LSN 7, whose first anchor is later than
    // 2.5 ms, so the older base serves that target.
    let life = life(vec![base(1, 0, 2), base(2, 6, 7)]);

    let plan = plan_restore(&env, &life, &archive, &time(2 * MS + MS / 2))
        .await
        .unwrap();
    assert_eq!(plan.target_lsn, 5);
    assert_eq!(plan.base.meta.snapshot_id, 1);
    assert_eq!(plan.target_commit_ns, Some(2 * MS));

    let late = plan_restore(&env, &life, &archive, &time(3 * MS + MS / 2))
        .await
        .unwrap();
    assert_eq!(late.target_lsn, 7);
    assert_eq!(late.base.meta.snapshot_id, 2);

    assert!(matches!(
        plan_restore(&env, &life, &archive, &time(MS - 1_000)).await,
        Err(RestoreError::TargetBeforeFirstAnchor {
            first_anchor_ns: MS,
            ..
        })
    ));
}

#[tokio::test]
async fn an_lsn_target_plans_the_segments_the_cut_and_refused_writes() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    three_segments(&env, dir.path()).await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 0, 2)]);

    let plan = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(8))
        .await
        .unwrap();
    let firsts: Vec<u64> = plan.segments.iter().map(|s| s.first_lsn).collect();
    assert_eq!(firsts, [1, 6]);
    assert_eq!(
        plan.refused,
        [7],
        "LSN 7 was refused by a marker above the target"
    );
    assert_eq!(plan.aborts_scanned_through, Some(12));
    let cut = plan.cut.as_ref().unwrap();
    assert_eq!(cut.first_lsn, 6);
    assert_eq!(cut.dropped_records, 1);
    assert_eq!(cut.kept_bytes % 4096, 0);

    assert!(matches!(
        plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(13)).await,
        Err(RestoreError::Coverage(CoverageError::EndsBeforeTarget {
            archived_through: 12,
            target: 13
        }))
    ));
}

#[tokio::test]
async fn a_target_inside_a_missing_segment_names_the_range() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    three_segments(&env, dir.path()).await;
    let crc = crate::wal::archiver::segment_crc32c(&dir.path().join("seg-6")).unwrap();
    env.cold
        .delete_archived_wal_segment(NODE, INC, 6, &[crc])
        .await
        .unwrap();
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 0, 2)]);

    let err = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(8))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            RestoreError::Coverage(CoverageError::Gap {
                from: 6,
                to: 8,
                replay_start: 1,
                target: 8
            })
        ),
        "{err}"
    );
    assert!(err.to_string().contains("6..=8"), "{err}");
}

/// The base holds writes through LSN 7, inside the missing segment. The
/// anchors left resolve 3.5 ms to LSN 5, below the base, yet the gap is
/// the cause, so the restore names it instead of refusing the base.
#[tokio::test]
async fn a_time_target_across_a_gap_names_the_range_before_judging_the_base() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    three_segments(&env, dir.path()).await;
    let crc = crate::wal::archiver::segment_crc32c(&dir.path().join("seg-6")).unwrap();
    env.cold
        .delete_archived_wal_segment(NODE, INC, 6, &[crc])
        .await
        .unwrap();
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 6, 7)]);

    let err = plan_restore(&env, &life, &archive, &time(3 * MS + MS / 2))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            RestoreError::Coverage(CoverageError::Gap {
                from: 6,
                to: 9,
                replay_start: 6,
                target: 12
            })
        ),
        "{err}"
    );
    assert!(err.to_string().contains("6..=9"), "{err}");
}

/// No anchor is later than the target, so nothing bounds the batches it
/// covers. A whole archive refuses the target. A segment missing after
/// the last anchor names its range.
#[tokio::test]
async fn a_time_target_past_the_last_anchor_is_refused_and_names_a_gap() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    use Rec::*;
    archive_segment(
        &env,
        dir.path(),
        1,
        &[Put, Put, Anchor(MS), Put, Anchor(2 * MS)],
    )
    .await;
    archive_segment(&env, dir.path(), 6, &[Put, Put]).await;
    archive_segment(&env, dir.path(), 8, &[Put, Put]).await;
    let life = life(vec![base(1, 0, 2)]);

    let whole = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let err = plan_restore(&env, &life, &whole, &time(3 * MS))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            RestoreError::NoAnchorPastTarget {
                anchored_lsn: 5,
                archived_through: 9,
                ..
            }
        ),
        "{err}"
    );

    let crc = crate::wal::archiver::segment_crc32c(&dir.path().join("seg-6")).unwrap();
    env.cold
        .delete_archived_wal_segment(NODE, INC, 6, &[crc])
        .await
        .unwrap();
    let gapped = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let err = plan_restore(&env, &life, &gapped, &time(3 * MS))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            RestoreError::Coverage(CoverageError::Gap {
                from: 6,
                to: 7,
                replay_start: 6,
                target: 9
            })
        ),
        "{err}"
    );
    assert!(err.to_string().contains("6..=7"), "{err}");
}

fn part(origin: u64, part: u32, parts: u32) -> Rec {
    Rec::Group(crate::wal::WriteGroup::part_of(origin, part, parts))
}

/// A batch insert whose two rows landed in two parts of its group: a cut
/// between them refuses the whole insert, and a cut after both keeps it.
#[tokio::test]
async fn a_cut_between_two_rows_of_one_batch_insert_refuses_the_whole_insert() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    use Rec::*;
    archive_segment(
        &env,
        dir.path(),
        1,
        &[
            Group(crate::wal::WriteGroup::OPENING),
            part(1, 1, 2),
            Put,
            part(1, 2, 2),
            Put,
            Anchor(MS),
        ],
    )
    .await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 0, 0)]);

    let split = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(3))
        .await
        .unwrap();
    assert_eq!(
        split.refused,
        [1, 2],
        "the opening record and the first row go with the second"
    );
    let whole = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(5))
        .await
        .unwrap();
    assert!(whole.refused.is_empty(), "{:?}", whole.refused);
}

/// A restore across a snapshot install starts from a base taken after it,
/// and is refused when there is none.
#[tokio::test]
async fn a_restore_across_a_snapshot_install_starts_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    use Rec::*;
    archive_segment(
        &env,
        dir.path(),
        1,
        &[Put, Put, Install, Put, Anchor(MS), Put],
    )
    .await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();

    let before_only = life(vec![base(1, 0, 1)]);
    assert!(matches!(
        plan_restore(&env, &before_only, &archive, &RestoreTarget::Lsn(4)).await,
        Err(RestoreError::NoBaseAfterSnapshotInstall {
            install_lsn: 3,
            target_lsn: 4
        })
    ));
    let early = plan_restore(&env, &before_only, &archive, &RestoreTarget::Lsn(2))
        .await
        .unwrap();
    assert_eq!(
        early.base.meta.snapshot_id, 1,
        "a target before the install replays from the earlier base"
    );

    let both = life(vec![base(1, 0, 1), base(2, 3, 3)]);
    let plan = plan_restore(&env, &both, &archive, &RestoreTarget::Lsn(4))
        .await
        .unwrap();
    assert_eq!(plan.base.meta.snapshot_id, 2);
}

#[tokio::test]
async fn a_target_below_every_base_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    three_segments(&env, dir.path()).await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 4, 5)]);
    assert!(matches!(
        plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(3)).await,
        Err(RestoreError::NoBaseAtOrBelow {
            target_lsn: 3,
            oldest_applied_high_lsn: 5
        })
    ));
}

/// A restore to the base replays no WAL, yet keeps every reservation the
/// archive holds after it.
#[tokio::test]
async fn a_restore_to_the_base_keeps_archived_reservations() {
    let dir = tempfile::tempdir().unwrap();
    let env = env(dir.path());
    use Rec::*;
    archive_segment(&env, dir.path(), 1, &[Put, Put, Put, Anchor(MS), Alloc(9)]).await;
    archive_segment(&env, dir.path(), 6, &[Alloc(20), Put]).await;
    let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
    let life = life(vec![base(1, 4, 4)]);

    let plan = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(4))
        .await
        .unwrap();
    assert!(plan.segments.is_empty(), "the base already holds LSN 4");
    assert_eq!(plan.target_commit_ns, Some(MS));
    assert_eq!(plan.surrogate_hwm, Some(20));
}

/// A life whose one base is in its store: a system catalog with the surrogate
/// mark `mark`, the node files `extra`, and one empty core through LSN 4.
pub(in crate::ctl::restore) async fn life_with_base(
    env: &RestoreEnv,
    dir: &std::path::Path,
    mark: u32,
    extra: Vec<SnapshotFile>,
) -> Life {
    let catalog = dir.join("base.redb");
    SystemCatalog::open(&catalog)
        .unwrap()
        .put_surrogate_hwm(mark)
        .unwrap();
    let mut files = vec![SnapshotFile {
        component: SnapshotComponent::SystemCatalog,
        path: SYSTEM_CATALOG_FILE.into(),
        bytes: std::fs::read(&catalog).unwrap(),
    }];
    files.extend(extra);
    let node = NodeSnapshot {
        files,
        metadata_applied_index: 0,
        metadata_captured_index: 0,
        metadata_timeline: 0,
    };
    let core = CoreSnapshot {
        stamp: ReplayStamp::through(4),
        files: Vec::new(),
        dirs: Vec::new(),
    };
    let mut life = life(Vec::new());
    let (meta, prefix) = create_base_snapshot_with(
        &life.store,
        vec![(0, core.to_bytes().unwrap())],
        &node,
        &[],
        "node-0",
        Some(&env.key),
        CdcParams::DEFAULT,
    )
    .await
    .unwrap();
    life.bases = vec![Base {
        prefix,
        meta,
        ..base(1, 4, 4)
    }];
    life
}

/// The restored directory of that restore holds the archived reservation, and
/// a base that reserved more keeps its own mark.
#[tokio::test]
async fn a_restore_to_the_base_raises_the_restored_surrogate_mark() {
    use Rec::*;

    for (base_mark, restored_mark) in [(9, 20), (50, 50)] {
        let dir = tempfile::tempdir().unwrap();
        let env = env(dir.path());
        archive_segment(&env, dir.path(), 1, &[Put, Put, Put, Anchor(MS), Alloc(9)]).await;
        archive_segment(&env, dir.path(), 6, &[Alloc(20), Put]).await;
        let life = life_with_base(&env, dir.path(), base_mark, Vec::new()).await;
        let archive = Archive::list(&env.cold, NODE, INC).await.unwrap();
        let plan = plan_restore(&env, &life, &archive, &RestoreTarget::Lsn(4))
            .await
            .unwrap();
        assert!(plan.segments.is_empty() && plan.metadata.is_none());

        execute_plan(&env, &life, &archive, &plan, SurrogateMark::ThisRestore)
            .await
            .unwrap();
        let restored = SystemCatalog::open(&env.data_dir.join(SYSTEM_CATALOG_FILE)).unwrap();
        assert_eq!(restored.get_surrogate_hwm().unwrap(), restored_mark);
    }
}
