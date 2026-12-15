// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::backup_envelope::types::{DEFAULT_MAX_TOTAL_BYTES, EnvelopeMeta};
use crate::backup_envelope::write::EnvelopeWriter;

fn meta() -> EnvelopeMeta {
    EnvelopeMeta {
        tenant_id: 77,
        source_vshard_count: 256,
        hash_seed: 0xCAFE,
        snapshot_watermark: 999,
    }
}

fn test_kek() -> [u8; 32] {
    [0xA1u8; 32]
}

fn test_kek2() -> [u8; 32] {
    [0xB2u8; 32]
}

fn make_writer_with_sections() -> EnvelopeWriter {
    let mut w = EnvelopeWriter::new(meta());
    w.push_section(1, b"alpha payload".to_vec()).unwrap();
    w.push_section(2, b"beta data chunk".to_vec()).unwrap();
    w.push_section(3, vec![]).unwrap();
    w
}

#[test]
fn encrypted_parse_rejects_huge_section_count_with_tiny_body_before_allocation() {
    let kek = test_kek();
    let mut bytes = EnvelopeWriter::new(meta())
        .finalize_encrypted(&kek)
        .unwrap();
    bytes[40..42].copy_from_slice(&u16::MAX.to_le_bytes());
    let header_crc = crc32c::crc32c(&bytes[..48]);
    bytes[48..52].copy_from_slice(&header_crc.to_le_bytes());
    let trailer_start = bytes.len() - TRAILER_LEN;
    let trailer_crc = crc32c::crc32c(&bytes[..trailer_start]);
    bytes[trailer_start..].copy_from_slice(&trailer_crc.to_le_bytes());
    assert_eq!(
        parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek),
        Err(EnvelopeError::Truncated)
    );
}

#[test]
fn encrypted_parse_rejects_u64_body_len_over_u32_max_without_truncation() {
    let kek = test_kek();
    let mut w = EnvelopeWriter::new(meta());
    w.push_section(1, b"alpha".to_vec()).unwrap();
    let mut bytes = w.finalize_encrypted(&kek).unwrap();

    let body_len_offset = HEADER_LEN + CRYPTO_BLOCK_LEN + 8;
    let huge_u64 = (u32::MAX as u64) + 21;
    bytes[body_len_offset..body_len_offset + 8].copy_from_slice(&huge_u64.to_le_bytes());
    let trailer_start = bytes.len() - TRAILER_LEN;
    let trailer_crc = crc32c::crc32c(&bytes[..trailer_start]);
    bytes[trailer_start..].copy_from_slice(&trailer_crc.to_le_bytes());

    assert_eq!(
        parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek),
        Err(EnvelopeError::Truncated)
    );
}

#[test]
fn encrypted_roundtrips_with_correct_kek() {
    let kek = test_kek();
    let w = make_writer_with_sections();
    let bytes = w.finalize_encrypted(&kek).unwrap();

    let env = parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap();
    assert_eq!(env.meta, meta());
    assert_eq!(env.sections.len(), 3);
    assert_eq!(env.sections[0].origin_node_id, 1);
    assert_eq!(env.sections[0].body, b"alpha payload");
    assert_eq!(env.sections[1].origin_node_id, 2);
    assert_eq!(env.sections[1].body, b"beta data chunk");
    assert_eq!(env.sections[2].body, b"");
}

#[test]
fn wrong_kek_returns_wrong_backup_kek_error() {
    let kek = test_kek();
    let wrong_kek = test_kek2();

    let w = make_writer_with_sections();
    let bytes = w.finalize_encrypted(&kek).unwrap();

    assert_eq!(
        parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &wrong_kek).unwrap_err(),
        EnvelopeError::WrongBackupKek,
    );
}

#[test]
fn tampering_with_section_body_fails_auth_tag() {
    let kek = test_kek();
    let mut w = EnvelopeWriter::new(meta());
    w.push_section(1, b"secret data".to_vec()).unwrap();
    let mut bytes = w.finalize_encrypted(&kek).unwrap();

    // Locate the first section's ciphertext start:
    // HEADER(52) + CRYPTO_BLOCK(68) + origin(8) + body_len(8) + nonce(12) = 148
    let ct_start = HEADER_LEN + CRYPTO_BLOCK_LEN + 8 + 8 + 12;
    bytes[ct_start] ^= 0xFF; // flip one byte

    // Also fix the ciphertext CRC so it doesn't fail on wire check before crypto.
    let ct_len_start = HEADER_LEN + CRYPTO_BLOCK_LEN + 8;
    let ct_len =
        u64::from_le_bytes(bytes[ct_len_start..ct_len_start + 8].try_into().unwrap()) as usize;
    let crc_start = ct_start + ct_len;
    let new_crc = crc32c::crc32c(&bytes[ct_start..crc_start]);
    bytes[crc_start..crc_start + 4].copy_from_slice(&new_crc.to_le_bytes());

    // Also fix the trailer CRC.
    let trailer_start = bytes.len() - TRAILER_LEN;
    let new_trailer = crc32c::crc32c(&bytes[..trailer_start]);
    bytes[trailer_start..].copy_from_slice(&new_trailer.to_le_bytes());

    let err = parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err();
    assert_eq!(err, EnvelopeError::DecryptionFailed);
}

#[test]
fn tampering_with_wrapped_dek_fails_decryption() {
    let kek = test_kek();
    let mut w = EnvelopeWriter::new(meta());
    w.push_section(1, b"data".to_vec()).unwrap();
    let mut bytes = w.finalize_encrypted(&kek).unwrap();

    // wrapped_dek starts at HEADER(52) + fingerprint(8) + dek_nonce(12) = 72
    let wd_start = HEADER_LEN + 8 + 12;
    bytes[wd_start] ^= 0xFF;

    // Fix trailer CRC so decryption is attempted.
    let trailer_start = bytes.len() - TRAILER_LEN;
    let new_trailer = crc32c::crc32c(&bytes[..trailer_start]);
    bytes[trailer_start..].copy_from_slice(&new_trailer.to_le_bytes());

    let err = parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err();
    assert_eq!(err, EnvelopeError::DecryptionFailed);
}

#[test]
fn backup_kek_and_wal_kek_are_independent() {
    // Write two different key files and verify that `FileKeyProvider`-like
    // usage returns distinct keys. Here we simulate the independence by
    // showing two different byte arrays produce different fingerprints —
    // which is what matters for the separate-KEK requirement.
    let wal_kek = [0x11u8; 32];
    let backup_kek = [0x22u8; 32];

    assert_ne!(
        kek_fingerprint(&wal_kek),
        kek_fingerprint(&backup_kek),
        "wal kek and backup kek must have different fingerprints"
    );

    // A backup encrypted with backup_kek cannot be opened with wal_kek.
    let mut w = EnvelopeWriter::new(meta());
    w.push_section(1, b"payload".to_vec()).unwrap();
    let bytes = w.finalize_encrypted(&backup_kek).unwrap();

    assert_eq!(
        parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &wal_kek).unwrap_err(),
        EnvelopeError::WrongBackupKek,
    );

    // And succeeds with backup_kek.
    let env = parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &backup_kek).unwrap();
    assert_eq!(env.sections[0].body, b"payload");
}

#[test]
fn empty_envelope_encrypted_roundtrips() {
    let kek = test_kek();
    let bytes = EnvelopeWriter::new(meta())
        .finalize_encrypted(&kek)
        .unwrap();
    let env = parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap();
    assert_eq!(env.meta, meta());
    assert!(env.sections.is_empty());
}

fn recompute_header_and_trailer_crcs(bytes: &mut [u8]) {
    let header_crc = crc32c::crc32c(&bytes[..48]);
    bytes[48..52].copy_from_slice(&header_crc.to_le_bytes());
    let trailer_start = bytes.len() - TRAILER_LEN;
    let trailer_crc = crc32c::crc32c(&bytes[..trailer_start]);
    bytes[trailer_start..].copy_from_slice(&trailer_crc.to_le_bytes());
}

fn section_ranges(bytes: &[u8]) -> Vec<(usize, usize)> {
    let section_count = u16::from_le_bytes(read2(&bytes[40..42]));
    let mut cursor = HEADER_LEN + CRYPTO_BLOCK_LEN;
    let mut ranges = Vec::with_capacity(section_count as usize);
    for _ in 0..section_count {
        let ct_len = u64::from_le_bytes(read8(&bytes[cursor + 8..cursor + 16])) as usize;
        let end = cursor + ENC_SECTION_OVERHEAD + ct_len;
        ranges.push((cursor, end));
        cursor = end;
    }
    ranges
}

#[test]
fn header_tamper_fails_on_populated_and_empty_envelopes() {
    let kek = test_kek();
    for orig in [
        make_writer_with_sections()
            .finalize_encrypted(&kek)
            .unwrap(),
        EnvelopeWriter::new(meta())
            .finalize_encrypted(&kek)
            .unwrap(),
    ] {
        // flags(5), reserved(6), tenant_id(8), source_vshard_count(16),
        // hash_seed(24), snapshot_watermark(32).
        for offset in [5usize, 6, 8, 16, 24, 32] {
            let mut tampered = orig.clone();
            tampered[offset] ^= 0x01;
            recompute_header_and_trailer_crcs(&mut tampered);
            assert_eq!(
                parse_encrypted(&tampered, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
                EnvelopeError::DecryptionFailed,
                "tampered header offset {offset} must fail authentication"
            );
        }
    }
}

#[test]
fn origin_node_id_tamper_fails() {
    let kek = test_kek();
    let orig = make_writer_with_sections()
        .finalize_encrypted(&kek)
        .unwrap();
    let ranges = section_ranges(&orig);

    let mut tampered = orig.clone();
    tampered[ranges[0].0] ^= 0x01;
    recompute_header_and_trailer_crcs(&mut tampered);
    assert_eq!(
        parse_encrypted(&tampered, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );

    let mut sentinel = orig;
    sentinel[ranges[0].0..ranges[0].0 + 8]
        .copy_from_slice(&crate::backup_envelope::SECTION_ORIGIN_CATALOG_ROWS.to_le_bytes());
    recompute_header_and_trailer_crcs(&mut sentinel);
    assert_eq!(
        parse_encrypted(&sentinel, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
}

#[test]
fn section_reorder_fails() {
    let kek = test_kek();
    let orig = make_writer_with_sections()
        .finalize_encrypted(&kek)
        .unwrap();
    let ranges = section_ranges(&orig);
    let tail_start = ranges.last().unwrap().1;

    let mut reordered = Vec::with_capacity(orig.len());
    reordered.extend_from_slice(&orig[..HEADER_LEN + CRYPTO_BLOCK_LEN]);
    reordered.extend_from_slice(&orig[ranges[1].0..ranges[1].1]);
    reordered.extend_from_slice(&orig[ranges[0].0..ranges[0].1]);
    reordered.extend_from_slice(&orig[ranges[2].0..ranges[2].1]);
    reordered.extend_from_slice(&orig[tail_start..]);
    recompute_header_and_trailer_crcs(&mut reordered);

    assert_eq!(
        parse_encrypted(&reordered, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
}

#[test]
fn section_drop_and_duplicate_fail() {
    let kek = test_kek();
    let orig = make_writer_with_sections()
        .finalize_encrypted(&kek)
        .unwrap();
    let ranges = section_ranges(&orig);
    let tail_start = ranges.last().unwrap().1;

    // Drop the last section and decrement section_count to 2.
    let mut drop_last = Vec::new();
    drop_last.extend_from_slice(&orig[..HEADER_LEN + CRYPTO_BLOCK_LEN]);
    drop_last.extend_from_slice(&orig[ranges[0].0..ranges[0].1]);
    drop_last.extend_from_slice(&orig[ranges[1].0..ranges[1].1]);
    drop_last.extend_from_slice(&orig[tail_start..]);
    drop_last[40..42].copy_from_slice(&2u16.to_le_bytes());
    recompute_header_and_trailer_crcs(&mut drop_last);
    assert_eq!(
        parse_encrypted(&drop_last, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );

    // Drop the middle section and decrement section_count to 2.
    let mut drop_mid = Vec::new();
    drop_mid.extend_from_slice(&orig[..HEADER_LEN + CRYPTO_BLOCK_LEN]);
    drop_mid.extend_from_slice(&orig[ranges[0].0..ranges[0].1]);
    drop_mid.extend_from_slice(&orig[ranges[2].0..ranges[2].1]);
    drop_mid.extend_from_slice(&orig[tail_start..]);
    drop_mid[40..42].copy_from_slice(&2u16.to_le_bytes());
    recompute_header_and_trailer_crcs(&mut drop_mid);
    assert_eq!(
        parse_encrypted(&drop_mid, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );

    // Drop a section without updating section_count.
    let mut drop_uncounted = Vec::new();
    drop_uncounted.extend_from_slice(&orig[..HEADER_LEN + CRYPTO_BLOCK_LEN]);
    drop_uncounted.extend_from_slice(&orig[ranges[0].0..ranges[0].1]);
    drop_uncounted.extend_from_slice(&orig[ranges[1].0..ranges[1].1]);
    drop_uncounted.extend_from_slice(&orig[tail_start..]);
    recompute_header_and_trailer_crcs(&mut drop_uncounted);
    assert_eq!(
        parse_encrypted(&drop_uncounted, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::Truncated
    );

    // Duplicate a section and increment section_count to 4.
    let mut duplicated = Vec::new();
    duplicated.extend_from_slice(&orig[..tail_start]);
    duplicated.extend_from_slice(&orig[ranges[0].0..ranges[0].1]);
    duplicated.extend_from_slice(&orig[tail_start..]);
    duplicated[40..42].copy_from_slice(&4u16.to_le_bytes());
    recompute_header_and_trailer_crcs(&mut duplicated);
    assert_eq!(
        parse_encrypted(&duplicated, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
}

#[test]
fn manifest_mac_tamper_and_plaintext_envelope_fail() {
    let kek = test_kek();
    let mut bytes = make_writer_with_sections()
        .finalize_encrypted(&kek)
        .unwrap();
    let mac_byte = bytes.len() - TRAILER_LEN - 1;
    bytes[mac_byte] ^= 0x01;
    recompute_header_and_trailer_crcs(&mut bytes);
    assert_eq!(
        parse_encrypted(&bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );

    let mut plain_writer = EnvelopeWriter::new(meta());
    plain_writer.push_section(1, vec![0xAAu8; 256]).unwrap();
    let plain_bytes = plain_writer.finalize();
    assert_eq!(
        parse_encrypted(&plain_bytes, DEFAULT_MAX_TOTAL_BYTES, &kek).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
}

#[test]
fn direct_section_aead_rejects_mismatched_aad() {
    let key = [0x33u8; 32];
    let nonce = [0x44u8; 12];
    let header_prefix = [0x55u8; 48];
    let aad = build_section_aad(&header_prefix, 0, 10, SectionKind::NodeData);
    let ct = aes_encrypt_aad(&key, &nonce, &aad, b"secret").unwrap();

    assert_eq!(aes_decrypt_aad(&key, &nonce, &aad, &ct).unwrap(), b"secret");
    // Wrong section index.
    let bad_idx = build_section_aad(&header_prefix, 1, 10, SectionKind::NodeData);
    assert_eq!(
        aes_decrypt_aad(&key, &nonce, &bad_idx, &ct).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
    // Wrong origin_node_id.
    let bad_origin = build_section_aad(&header_prefix, 0, 11, SectionKind::NodeData);
    assert_eq!(
        aes_decrypt_aad(&key, &nonce, &bad_origin, &ct).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
    // Wrong section kind.
    let bad_kind = build_section_aad(&header_prefix, 0, 10, SectionKind::CatalogRows);
    assert_eq!(
        aes_decrypt_aad(&key, &nonce, &bad_kind, &ct).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
    // Tampered header prefix.
    let mut bad_header = header_prefix;
    bad_header[8] ^= 0x01;
    let bad_hdr_aad = build_section_aad(&bad_header, 0, 10, SectionKind::NodeData);
    assert_eq!(
        aes_decrypt_aad(&key, &nonce, &bad_hdr_aad, &ct).unwrap_err(),
        EnvelopeError::DecryptionFailed
    );
}
