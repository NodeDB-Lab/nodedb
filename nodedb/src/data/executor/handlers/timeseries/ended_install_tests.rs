use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::timeseries::cagg_test_support::{
    COLLECTION, ROWS_A, TENANT, flush, ingest,
};
use crate::types::{DatabaseId, TenantId};
use nodedb_columnar::VersionCut;
use nodedb_types::timeseries::TimeRange;

fn key() -> TsCollectionKey {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TENANT),
        COLLECTION.to_string(),
    )
}

/// The ended copy of the flushed partition of `core`: its files and its
/// meta with `ended_at` set.
fn ended_copy(core: &CoreLoop, ended_at: i64) -> EndedPartitionInstall {
    let registry = core.ts_registries.get(&key()).expect("registry");
    let (_, entry) = registry.iter().next().expect("a partition");
    let dir = core.ts_dir_of(&key()).join(&entry.dir_name);
    let mut files = Vec::new();
    for file in std::fs::read_dir(&dir).expect("read dir").flatten() {
        let name = file.file_name().to_string_lossy().into_owned();
        if name == PARTITION_META || name == TS_STAMP_FILE {
            continue;
        }
        files.push((name, std::fs::read(file.path()).expect("read file")));
    }
    let mut meta = entry.meta.clone();
    meta.ended_at = Some(ended_at);
    EndedPartitionInstall { meta, files }
}

fn visible(core: &CoreLoop, cut: VersionCut) -> usize {
    core.ts_registries
        .get(&key())
        .expect("registry")
        .query_partitions(&TimeRange::new(i64::MIN, i64::MAX), cut)
        .len()
}

/// An ended partition sharing the live partition's `min_ts` installs
/// beside it, reads only below its end, installs once, and leaves on
/// rollback.
#[test]
fn an_ended_partition_installs_once_beside_the_live_one() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, ROWS_A, 1),
        crate::bridge::envelope::Status::Ok
    );
    flush(&mut core);
    let copy = ended_copy(&core, 50);

    let mut undo = Vec::new();
    let first = core
        .install_ts_ended_partition(&key(), copy.clone(), Some(&mut undo))
        .expect("install");
    let EndedPartitionInstalled::Installed(installed) = first else {
        panic!("the first install files the partition: {first:?}");
    };
    assert_eq!(undo.len(), 1);
    assert_eq!(visible(&core, VersionCut::At(49)), 2, "both below the end");
    assert_eq!(
        visible(&core, VersionCut::At(50)),
        1,
        "the live one at the end"
    );
    assert_eq!(
        core.ts_registries
            .get(&key())
            .expect("registry")
            .current_partitions()
            .count(),
        1,
        "an ended partition is never current"
    );

    let again = core
        .install_ts_ended_partition(&key(), copy, None)
        .expect("install again");
    assert_eq!(
        again,
        EndedPartitionInstalled::AlreadyPresent(installed.clone())
    );

    core.rollback_undo_log(0, TENANT, undo).expect("rollback");
    assert_eq!(visible(&core, VersionCut::At(49)), 1);
    assert!(!core.ts_dir_of(&key()).join(&installed.dir_name).exists());
}

/// A restart reloads the installed partition, and an install after it
/// is a no-op.
#[test]
fn an_installed_partition_survives_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let copy = {
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        assert_eq!(
            ingest(&mut core, ROWS_A, 1),
            crate::bridge::envelope::Status::Ok
        );
        flush(&mut core);
        let copy = ended_copy(&core, 50);
        core.install_ts_ended_partition(&key(), copy.clone(), None)
            .expect("install");
        copy
    };
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.ensure_ts_registry(TenantId::new(TENANT), DatabaseId::DEFAULT, COLLECTION)
        .expect("load");
    assert_eq!(visible(&core, VersionCut::At(49)), 2);
    let again = core
        .install_ts_ended_partition(&key(), copy, None)
        .expect("install again");
    assert!(matches!(again, EndedPartitionInstalled::AlreadyPresent(_)));
}

/// The redo sub-record installs the partition on replay, and a second
/// replay of it installs nothing.
#[test]
fn the_redo_sub_record_replays_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, ROWS_A, 1),
        crate::bridge::envelope::Status::Ok
    );
    flush(&mut core);
    let copy = ended_copy(&core, 50);
    let payload = crate::wal::TimeseriesEndedPartitionRedo {
        collection: COLLECTION.to_string(),
        meta: copy.meta,
        files: copy.files,
    }
    .encode()
    .expect("encode");
    let record = nodedb_wal::WalRecord::new(nodedb_wal::record::WalRecordArgs {
        record_type: nodedb_wal::record::RecordType::TimeseriesBatch as u32,
        lsn: 9,
        tenant_id: TENANT,
        vshard_id: 0,
        database_id: 0,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");
    let tombstones = nodedb_wal::TombstoneSet::new();
    core.replay_timeseries_wal(std::slice::from_ref(&record), 1, &tombstones);
    assert_eq!(visible(&core, VersionCut::At(49)), 2);
    core.replay_timeseries_wal(std::slice::from_ref(&record), 1, &tombstones);
    assert_eq!(visible(&core, VersionCut::At(49)), 2, "installed once");
}

#[test]
fn a_carried_meta_or_stamp_file_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(
        ingest(&mut core, ROWS_A, 1),
        crate::bridge::envelope::Status::Ok
    );
    flush(&mut core);
    let mut copy = ended_copy(&core, 50);
    copy.files.push((TS_STAMP_FILE.into(), vec![1]));
    assert!(core.install_ts_ended_partition(&key(), copy, None).is_err());
    let mut open = ended_copy(&core, 50);
    open.meta.ended_at = None;
    assert!(core.install_ts_ended_partition(&key(), open, None).is_err());
}

/// Plaintext files install under the core's segment key: the stored
/// files are encrypted, and the partition reads back with that key.
#[test]
fn an_ended_partition_installs_under_the_core_key() {
    use nodedb_wal::crypto::WalEncryptionKey;

    let source_dir = tempfile::tempdir().expect("tempdir");
    let copy = {
        let (mut core, _tx, _rx) = make_core_with_dir(source_dir.path());
        assert_eq!(
            ingest(&mut core, ROWS_A, 1),
            crate::bridge::envelope::Status::Ok
        );
        flush(&mut core);
        ended_copy(&core, 50)
    };
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.set_ts_segment_kek(kek.clone());
    let EndedPartitionInstalled::Installed(installed) = core
        .install_ts_ended_partition(&key(), copy.clone(), None)
        .expect("install")
    else {
        panic!("the install files the partition");
    };
    let part_dir = core.ts_dir_of(&key()).join(&installed.dir_name);
    for (name, _) in &copy.files {
        let stored = std::fs::read(part_dir.join(name)).expect("stored file");
        assert!(
            crate::engine::timeseries::columnar_segment::encrypt::is_encrypted(&stored)
                .expect("sniff"),
            "{name} is stored encrypted"
        );
    }
    let read = crate::data::executor::handlers::timeseries::partition_read::read_ts_partition(
        &part_dir,
        "test",
        Some(&kek),
    )
    .expect("the partition reads with the core key");
    assert_eq!(read.columns.len(), read.schema.columns.len());
    assert_eq!(
        core.install_ts_ended_partition(&key(), copy, None)
            .expect("again"),
        EndedPartitionInstalled::AlreadyPresent(installed),
        "the identity names the plaintext"
    );
}
