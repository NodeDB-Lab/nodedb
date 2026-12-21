use super::*;

fn test_key() -> nodedb_wal::crypto::WalEncryptionKey {
    nodedb_wal::crypto::WalEncryptionKey::from_bytes(&[0x42u8; 32]).unwrap()
}

#[test]
fn roundtrip_bytes() {
    let footer = SegmentFooter::new("node-1", 0xDEADBEEF, Lsn::new(10), Lsn::new(99));
    let bytes = footer.to_bytes();
    let parsed = SegmentFooter::from_bytes(&bytes).unwrap();
    assert_eq!(footer, parsed);
}

#[test]
fn invalid_magic_rejected() {
    let mut bytes = [0u8; FOOTER_SIZE];
    bytes[0..4].copy_from_slice(b"NOPE");
    assert!(SegmentFooter::from_bytes(&bytes).is_err());
}

#[test]
fn another_format_version_rejected() {
    let footer = SegmentFooter::new("node-1", 0, Lsn::new(1), Lsn::new(2));
    let mut bytes = footer.to_bytes();
    bytes[4..6].copy_from_slice(&(FORMAT_VERSION + 1).to_le_bytes());
    let err = SegmentFooter::from_bytes(&bytes).unwrap_err();
    assert!(
        matches!(err, crate::Error::SegmentCorrupted { .. }),
        "expected SegmentCorrupted, got {err:?}"
    );
}

#[test]
fn write_and_read_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.seg");

    // Write some data + footer (unencrypted path).
    std::fs::write(&path, b"segment data here").unwrap();
    let footer = SegmentFooter::new("test", 42, Lsn::new(1), Lsn::new(50));
    footer.write_to(&path).unwrap();

    // Read back.
    let read_footer = SegmentFooter::read_from(&path).unwrap();
    assert_eq!(read_footer.checksum, 42);
    assert_eq!(read_footer.min_lsn, Lsn::new(1));
    assert_eq!(read_footer.max_lsn, Lsn::new(50));
}

#[test]
fn write_and_read_file_encrypted_restart_roundtrip() {
    // equivalent for segment-store: write encrypted, simulate restart
    // by creating a new key instance (same bytes, fresh in-memory epoch),
    // and verify decryption still succeeds using the on-disk preamble epoch.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("enc.seg");

    let data = b"secret segment payload";
    let footer = SegmentFooter::new("node-1", 0xABCD, Lsn::new(5), Lsn::new(100));

    // Write with key_v1 (epoch chosen randomly at construction).
    let key_v1 = test_key();
    write_encrypted_segment(dir.path(), "enc.seg", data, &footer, Some(&key_v1)).unwrap();

    // Simulate restart: new key instance with same bytes but different
    // in-memory epoch. Decryption MUST use the epoch from the on-disk preamble.
    let key_v2 = test_key(); // fresh random epoch
    let plaintext = read_encrypted_segment(&path, Some(&key_v2)).unwrap();
    assert_eq!(plaintext, data);
}

#[test]
fn envelope_authenticates_data_and_footer() {
    let data = b"layout test";
    let footer = SegmentFooter::new("n", 0, Lsn::new(1), Lsn::new(1));
    let key = test_key();
    let raw = encrypt_untrusted_segment_bytes(data, &footer, &key).unwrap();

    assert_eq!(&raw[..4], &STORAGE_SEGMENT_ENVELOPE_MAGIC);
    assert_eq!(
        raw.len(),
        nodedb_wal::crypto::SEGMENT_ENVELOPE_PREAMBLE_SIZE
            + data.len()
            + FOOTER_SIZE
            + nodedb_wal::crypto::AUTH_TAG_SIZE
    );
    assert!(!raw.ends_with(b"SYNS"), "footer must be inside AEAD");
    assert_eq!(decrypt_untrusted_segment_bytes(&raw, &key).unwrap(), data);

    let mut tampered = raw;
    let last = tampered.len() - 1;
    tampered[last] ^= 1;
    assert!(decrypt_untrusted_segment_bytes(&tampered, &key).is_err());
}

#[test]
fn identical_segments_use_independent_current_envelopes() {
    let data = b"same data, same lsn";
    let footer = SegmentFooter::new("n", 0, Lsn::ZERO, Lsn::ZERO);
    let key = test_key();
    let first = encrypt_untrusted_segment_bytes(data, &footer, &key).unwrap();
    let second = encrypt_untrusted_segment_bytes(data, &footer, &key).unwrap();
    assert_ne!(first, second);
    assert_eq!(decrypt_untrusted_segment_bytes(&first, &key).unwrap(), data);
    assert_eq!(
        decrypt_untrusted_segment_bytes(&second, &key).unwrap(),
        data
    );
}

#[test]
fn plaintext_and_legacy_epoch_layout_are_rejected_at_untrusted_boundary() {
    let footer = SegmentFooter::new("n", 0, Lsn::ZERO, Lsn::ZERO);
    let key = test_key();
    let plaintext = plaintext_segment_bytes(b"crc-valid plaintext", &footer).unwrap();
    assert!(decrypt_untrusted_segment_bytes(&plaintext, &key).is_err());

    let mut legacy = vec![0u8; 16];
    legacy[..4].copy_from_slice(b"SEGP");
    legacy.extend_from_slice(&plaintext);
    assert!(decrypt_untrusted_segment_bytes(&legacy, &key).is_err());
}

#[test]
fn unencrypted_segment_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plain.seg");

    let data = b"plain data";
    let footer = SegmentFooter::new("n", 99, Lsn::new(1), Lsn::new(5));

    write_encrypted_segment(dir.path(), "plain.seg", data, &footer, None).unwrap();
    let read_back = read_encrypted_segment(&path, None).unwrap();
    assert_eq!(read_back, data);
}

#[test]
fn created_by_truncates_long_names() {
    let footer = SegmentFooter::new(
        "this-is-a-very-long-node-name-that-exceeds-32-bytes",
        0,
        Lsn::ZERO,
        Lsn::ZERO,
    );
    // Should not panic, truncates to 32 bytes.
    let bytes = footer.to_bytes();
    let parsed = SegmentFooter::from_bytes(&bytes).unwrap();
    assert_eq!(parsed.created_by[..4], *b"this");
}

/// The segment is published by rename, so the destination is never left
/// truncated and the staging file never survives.
#[test]
fn write_publishes_atomically_and_leaves_no_staging_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("plain.seg");
    let footer = SegmentFooter::new("n", 1, Lsn::new(1), Lsn::new(2));

    write_encrypted_segment(
        dir.path(),
        "plain.seg",
        b"first version, longer",
        &footer,
        None,
    )
    .unwrap();
    write_encrypted_segment(dir.path(), "plain.seg", b"second", &footer, None).unwrap();

    assert_eq!(read_encrypted_segment(&path, None).unwrap(), b"second");
    let entries: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .collect();
    assert_eq!(entries, vec!["plain.seg".to_string()]);
}

#[test]
fn lsn_ordering_preserved() {
    let footer = SegmentFooter::new("n", 0, Lsn::new(100), Lsn::new(200));
    assert!(footer.min_lsn < footer.max_lsn);
}
