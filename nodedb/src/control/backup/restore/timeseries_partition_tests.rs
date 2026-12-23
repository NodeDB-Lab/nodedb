use nodedb_types::timeseries::PartitionState;

use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnType, TimeKind};

/// A two-row partition written under `kek`, as a backup holds it.
fn backed_up(kek: Option<&WalEncryptionKey>) -> (TsFlushedPartitionBlob, PartitionMeta) {
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("v".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let columns = vec![
        ColumnData::Timestamp(vec![1_000, 2_000].into()),
        ColumnData::Float64(vec![1.5, 2.5].into()),
    ];
    let dicts = HashMap::new();
    let view = ColumnarFlushView {
        columns: &columns,
        schema: &schema,
        symbol_dicts: &dicts,
        row_count: 2,
        min_ts: 1_000,
        max_ts: 2_000,
        max_system_ts: 0,
    };
    let dir = tempfile::tempdir().expect("tempdir");
    let mut meta = ColumnarSegmentWriter::new(dir.path())
        .write_partition("ts-1", &view, 0, 0, kek)
        .expect("write");
    meta.ended_at = Some(9);
    meta.state = PartitionState::Sealed;
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir.path().join("ts-1")).expect("dir") {
        let entry = entry.expect("entry");
        let name = entry.file_name().to_string_lossy().into_owned();
        files.push((name, std::fs::read(entry.path()).expect("read")));
    }
    let blob = TsFlushedPartitionBlob {
        dir_name: "ts-1".into(),
        meta_bytes: zerompk::to_msgpack_vec(&meta).expect("meta"),
        files,
    };
    (blob, meta)
}

/// An encrypted backed-up partition re-encodes to plaintext files that
/// read with no key, the same files every time, with no meta or stamp.
#[test]
fn an_encrypted_partition_re_encodes_as_plaintext() {
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let (blob, meta) = backed_up(Some(&kek));
    let first = ended_partition_redo("m", "m", &blob, meta.clone(), Some(&kek)).expect("redo");
    let second = ended_partition_redo("m", "m", &blob, meta, Some(&kek)).expect("again");
    assert_eq!(first.files, second.files, "the re-encode is deterministic");
    assert_eq!(first.meta.ended_at, Some(9));
    assert!(
        first
            .files
            .iter()
            .all(|(name, bytes)| !INSTALL_WRITTEN.contains(&name.as_str())
                && !is_encrypted(bytes).expect("sniff")),
        "every file is plaintext and the install writes the meta"
    );
    let plain = TsFlushedPartitionBlob {
        dir_name: "re".into(),
        meta_bytes: Vec::new(),
        files: first.files,
    };
    let read = read_backed_up_partition("m", &plain, None).expect("reads with no key");
    let ColumnData::Float64(values) = &read.columns[1] else {
        panic!("the value column reads as floats");
    };
    assert_eq!(values.values(), [1.5, 2.5]);
}

/// A plaintext partition reads with no key, whatever key this server
/// holds. An encrypted one with no key here is refused.
#[test]
fn the_key_follows_the_files() {
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let (plain, _) = backed_up(None);
    assert!(
        segment_key("m", &plain, Some(&kek))
            .expect("plain")
            .is_none()
    );
    let (sealed, _) = backed_up(Some(&kek));
    assert!(
        segment_key("m", &sealed, Some(&kek))
            .expect("sealed")
            .is_some()
    );
    assert!(segment_key("m", &sealed, None).is_err());
}

#[test]
fn rejects_invalid_partition_filenames() {
    let (mut valid_blob, _) = backed_up(None);
    let schema_entry = valid_blob
        .files
        .drain(..)
        .find(|(name, _)| name == SCHEMA_FILE)
        .expect("schema.json");

    for bad in [
        "../escape",
        "/etc/passwd",
        "a/b",
        "a\\b",
        ".",
        "..",
        "",
        "bad\0name",
    ] {
        let blob = TsFlushedPartitionBlob {
            dir_name: "ts-1".into(),
            meta_bytes: Vec::new(),
            files: vec![schema_entry.clone(), (bad.to_string(), b"pwn".to_vec())],
        };
        let err = match read_backed_up_partition("m", &blob, None) {
            Ok(_) => panic!("must reject invalid partition filename {bad:?}"),
            Err(err) => err,
        };
        assert!(
            matches!(err, Error::Storage { .. }),
            "expected Storage error for {bad:?}, got {err:?}"
        );
    }

    // Also ensure no file is written outside a temporary directory on traversal.
    let parent = tempfile::tempdir().expect("parent");
    let child = parent.path().join("part");
    std::fs::create_dir(&child).expect("child");
    assert!(validate_partition_file_path("m", "ts-1", &child, "../escape").is_err());
    assert!(!parent.path().join("escape").exists());
}

#[test]
fn accepts_valid_partition_filenames() {
    let dir = tempfile::tempdir().expect("dir");
    for good in [
        "schema.json",
        "sparse_index.bin",
        "0123456789abcdef0123456789abcdef.col",
        "0123456789abcdef0123456789abcdef.sym",
    ] {
        let resolved =
            validate_partition_file_path("m", "ts-1", dir.path(), good).expect("valid filename");
        assert_eq!(resolved, dir.path().join(good));
        assert_eq!(resolved.parent(), Some(dir.path()));
    }
}
