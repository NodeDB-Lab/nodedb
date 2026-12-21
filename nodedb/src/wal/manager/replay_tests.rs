use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::NO_APPLY_KEY;
use nodedb_wal::record::{RecordType, WAL_FORMAT_VERSION, WAL_MAGIC, WalRecordArgs};

/// A WAL format version this build does not read.
const OTHER_FORMAT_VERSION: u16 = WAL_FORMAT_VERSION + 1;

fn put(wal: &WalManager, payload: &[u8]) -> Lsn {
    wal.appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            payload,
        )
        .expect("append")
}

/// The recovered end is the log as it opened. An append after open,
/// readable or not, never moves it.
#[test]
fn the_recovered_end_is_fixed_at_open() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");

    let last = {
        let wal = WalManager::open_for_testing(&path).expect("open wal");
        assert_eq!(wal.recovered_through(), Lsn::ZERO);
        put(&wal, b"a");
        put(&wal, b"b");
        wal.sync().expect("sync");
        assert_eq!(wal.recovered_through(), Lsn::ZERO);
        // The sync logs a time anchor, so the last record is not a put.
        Lsn::new(wal.next_lsn().as_u64() - 1)
    };

    let wal = WalManager::open_for_testing(&path).expect("reopen wal");
    assert_eq!(wal.recovered_through(), last);
    put(&wal, b"c");
    assert_eq!(wal.recovered_through(), last);
}

#[test]
fn time_anchors_survive_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");

    let live = {
        let wal = WalManager::open_for_testing(&path).expect("open wal");
        put(&wal, b"a");
        put(&wal, b"b");
        wal.sync().expect("sync");
        put(&wal, b"c");
        wal.sync().expect("sync");
        wal.time_anchors().anchors()
    };
    // The empty log's open anchor is in memory only.
    let persisted: Vec<_> = live.into_iter().filter(|a| a.lsn > 0).collect();
    assert_eq!(
        persisted.iter().map(|a| a.lsn).collect::<Vec<_>>(),
        vec![3, 5]
    );

    let wal = WalManager::open_for_testing(&path).expect("reopen wal");
    let records = wal.replay().expect("replay");
    assert_eq!(records.len(), 3, "anchors are not handed to engine replay");
    wal.anchor_recovered_tail();
    assert_eq!(wal.time_anchors().anchors(), persisted);

    let first_ns = persisted[0].hlc_wall_ns;
    assert_eq!(
        wal.time_anchors()
            .lsn_at_or_before(first_ns)
            .expect("lookup"),
        3
    );
    assert!(wal.time_anchors().lsn_at_or_before(first_ns - 1).is_err());
}

/// One record sealed in format `version`: header, then payload, with the
/// checksum computed over the declared version.
///
/// The framing is this build's. The checksum matches the declared version,
/// as it does for a record another build wrote, so the reader judges a
/// format gap and not damage.
fn record_with_format_version(lsn: u64, version: u16) -> Vec<u8> {
    let mut record = WalRecord::new(WalRecordArgs {
        record_type: RecordType::Put as u32,
        lsn,
        tenant_id: 1,
        vshard_id: 0,
        database_id: 0,
        payload: vec![7u8; 16],
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("build a record");
    record.header.format_version = version;
    record.header.crc32c = record.header.compute_checksum(&record.payload);
    let mut bytes = record.header.to_bytes().to_vec();
    bytes.extend_from_slice(&record.payload);
    bytes
}

/// A segment whose first record declares `version`.
fn write_segment_with_format_version(
    path: &std::path::Path,
    first_lsn: u64,
    version: u16,
) -> std::path::PathBuf {
    let bytes = record_with_format_version(first_lsn, version);
    let segment = nodedb_wal::segment::segment_path(path, first_lsn);
    std::fs::write(&segment, &bytes).expect("write the segment");
    segment
}

/// A valid store, then a newest segment holding no parseable record: the
/// zero-filled pages a crash can leave behind, which the next boot resumes.
fn wal_with_a_recordless_newest_segment(path: &std::path::Path) -> WalManager {
    {
        let wal = WalManager::open_for_testing(path).expect("open wal");
        put(&wal, b"a");
        wal.sync().expect("sync");
    }

    let wal = WalManager::open_for_testing(path).expect("reopen wal");
    let newest = nodedb_wal::segment::discover_segments(path)
        .expect("discover segments")
        .last()
        .expect("the boot's own segment")
        .first_lsn;
    // Written after open on purpose: open resumes the newest segment and may
    // rewrite its preamble, and the state under test is the one the gate
    // then reads back.
    std::fs::write(
        nodedb_wal::segment::segment_path(path, newest + 1_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a zero-filled segment");
    wal
}

#[test]
fn a_recordless_newest_segment_does_not_block_startup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    let wal = wal_with_a_recordless_newest_segment(&path);

    assert!(
        wal.validate_for_startup().is_ok(),
        "the newest segment holds no committed record, which torn_tail already warns \
         about, and the next boot resumes it. Refusing it here makes the store \
         permanently unbootable"
    );
}

/// A newest segment holding bytes no crash leaves behind is corruption,
/// not a torn tail.
#[test]
fn a_newest_segment_of_junk_blocks_startup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    let wal = wal_with_a_recordless_newest_segment(&path);
    let newest = nodedb_wal::segment::discover_segments(&path)
        .expect("discover segments")
        .last()
        .expect("the zero-filled segment")
        .path
        .clone();
    std::fs::write(&newest, b"NDBS-not-a-wal-record").expect("write junk");

    let error = wal
        .validate_for_startup()
        .expect_err("junk in the newest segment must be refused");
    assert!(
        matches!(error, crate::Error::SegmentCorrupted { .. }),
        "junk is corruption: {error}"
    );
}

#[test]
fn a_segment_with_no_records_behind_the_newest_still_blocks_startup() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    let wal = wal_with_a_recordless_newest_segment(&path);
    let segments = nodedb_wal::segment::discover_segments(&path).expect("discover segments");
    let recordless = segments.last().expect("the zero-filled segment");
    // A newer zero-filled segment becomes the newest, so the first one sits
    // behind it: nothing resumes that file, and the gate refuses it.
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, recordless.first_lsn + 2_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a newer zero-filled segment");

    let error = wal
        .validate_for_startup()
        .expect_err("a record-less segment behind the newest must be refused");
    assert!(
        matches!(error, crate::Error::SegmentCorrupted { .. }),
        "a record-less segment behind the newest is corruption: {error}"
    );
    let text = format!("{error}");
    assert!(
        text.contains(&recordless.path.display().to_string()),
        "the refusal must name the record-less segment: {text}"
    );
}

/// An encrypted store keeps its first record behind the preamble, so the
/// version has to be read from behind it too.
#[test]
fn a_store_with_a_preamble_says_which_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    {
        let wal = WalManager::open_for_testing(&path).expect("open wal");
        put(&wal, b"a");
        wal.sync().expect("sync");
    }
    let wal = WalManager::open_for_testing(&path).expect("reopen wal");
    let newest = nodedb_wal::segment::discover_segments(&path)
        .expect("discover segments")
        .last()
        .expect("the boot's own segment")
        .first_lsn;

    // A real preamble, not a zeroed one: the reader validates its own
    // version field and would reject a malformed preamble for the wrong
    // reason.
    let mut bytes = nodedb_wal::preamble::SegmentPreamble::new_wal([9, 9, 9, 9])
        .to_bytes()
        .to_vec();
    bytes.extend_from_slice(&record_with_format_version(
        newest + 1_000,
        OTHER_FORMAT_VERSION,
    ));
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 1_000),
        &bytes,
    )
    .expect("write an encrypted-format segment");
    // A newer segment, so the one above is not the tail the gate tolerates.
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 2_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a newer segment");

    let error = wal
        .validate_for_startup()
        .expect_err("another format behind a preamble must be refused");
    let text = format!("{error}");
    assert!(
        text.contains(&format!("version {OTHER_FORMAT_VERSION}")),
        "the version sits behind the preamble and the message must still name it: {text}"
    );
    assert!(
        text.contains(&format!("reads version {WAL_FORMAT_VERSION}")),
        "the message must name the version this build reads: {text}"
    );
}

/// A torn write that persists the magic and leaves the version zeroed is
/// not a format gap, and must not turn a bootable store into a refused one.
#[test]
fn a_zeroed_version_is_not_a_format_gap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    {
        let wal = WalManager::open_for_testing(&path).expect("open wal");
        put(&wal, b"a");
        wal.sync().expect("sync");
    }
    let wal = WalManager::open_for_testing(&path).expect("reopen wal");
    let newest = nodedb_wal::segment::discover_segments(&path)
        .expect("discover segments")
        .last()
        .expect("the boot's own segment")
        .first_lsn;

    // The magic of a real record, the version bytes never written.
    let mut bytes = vec![0u8; 64 * 1024];
    bytes[0..4].copy_from_slice(&WAL_MAGIC.to_le_bytes());
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 1_000),
        &bytes,
    )
    .expect("write a torn newest segment");

    assert!(
        wal.validate_for_startup().is_ok(),
        "a zeroed version is uninitialised bytes, not a format this build cannot read"
    );
}

/// A valid store, then a newer segment written in another format.
fn store_with_a_foreign_newest_segment(
    path: &std::path::Path,
    version: u16,
) -> (WalManager, std::path::PathBuf) {
    {
        let wal = WalManager::open_for_testing(path).expect("open wal");
        put(&wal, b"a");
        wal.sync().expect("sync");
    }
    let wal = WalManager::open_for_testing(path).expect("reopen wal");
    let newest = nodedb_wal::segment::discover_segments(path)
        .expect("discover segments")
        .last()
        .expect("the boot's own segment")
        .first_lsn;
    let segment = write_segment_with_format_version(path, newest + 1_000, version);
    (wal, segment)
}

/// The newest segment is the one the open recovers, so a store in another
/// format fails there, before validation runs. The refusal names the
/// segment and both versions: that is what tells a store written by another
/// build apart from a damaged one.
#[test]
fn the_open_refuses_a_newest_segment_in_another_format() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    let (_wal, segment) = store_with_a_foreign_newest_segment(&path, OTHER_FORMAT_VERSION);

    let error = match WalManager::open_for_testing(&path) {
        Ok(_) => panic!("a store written in another format must not open"),
        Err(error) => error,
    };
    let text = format!("{error}");

    assert!(
        text.contains(&segment.display().to_string()),
        "the refusal must name the segment: {text}"
    );
    assert!(
        text.contains(&format!("version {OTHER_FORMAT_VERSION}")),
        "the refusal must name the version it found: {text}"
    );
    assert!(
        text.contains(&format!("reads version {WAL_FORMAT_VERSION}")),
        "the refusal must name the version this build reads: {text}"
    );
    assert!(
        !text.contains("corrupted"),
        "a format gap is not corruption: {text}"
    );
}

/// The same gap behind the newest segment is out of the open's reach, so
/// startup validation is what finds it. That message also names the actions
/// that exist, which the WAL layer cannot know.
#[test]
fn validation_names_a_gap_behind_the_newest_segment() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    let (wal, segment) = store_with_a_foreign_newest_segment(&path, OTHER_FORMAT_VERSION);
    let newest = nodedb_wal::segment::discover_segments(&path)
        .expect("discover segments")
        .last()
        .expect("a segment")
        .first_lsn;
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 1_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a newer segment");

    let error = wal
        .validate_for_startup()
        .expect_err("a gap behind the tail is still a gap");
    let text = format!("{error}");

    assert!(
        text.contains(&segment.display().to_string()),
        "the message must name the segment: {text}"
    );
    assert!(
        text.contains(&format!("version {OTHER_FORMAT_VERSION}")),
        "the message must name the version it found, and it named none: {text}"
    );
    assert!(
        text.contains(&format!("reads version {WAL_FORMAT_VERSION}")),
        "the message must name the version this build reads: {text}"
    );
    assert!(
        !text.contains("corrupted"),
        "a format gap is reported as a version gap, never as corruption: {text}"
    );
    assert!(
        text.contains("re-create the data directory"),
        "the message must name an action that exists: {text}"
    );
}

/// The other side of the same branch: a segment that is not a WAL at all is
/// still corruption, and still says so.
#[test]
fn a_segment_that_is_not_a_wal_still_says_corrupted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("wal");
    {
        let wal = WalManager::open_for_testing(&path).expect("open wal");
        put(&wal, b"a");
        wal.sync().expect("sync");
    }
    let wal = WalManager::open_for_testing(&path).expect("reopen wal");
    let newest = nodedb_wal::segment::discover_segments(&path)
        .expect("discover segments")
        .last()
        .expect("a segment")
        .first_lsn;
    // No magic at all, which is what a truncated or overwritten file looks
    // like, as opposed to a file another version wrote. A newer segment
    // follows it so this one is not the tail, because the tail is the one
    // case the gate tolerates.
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 1_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a segment with no framing");
    std::fs::write(
        nodedb_wal::segment::segment_path(&path, newest + 2_000),
        vec![0u8; 64 * 1024],
    )
    .expect("write a newer zero-filled segment");

    let error = wal
        .validate_for_startup()
        .expect_err("a segment with no framing must be refused");
    let text = format!("{error}");
    assert!(
        text.contains("corrupted"),
        "a segment that is not a WAL is corruption: {text}"
    );
}
