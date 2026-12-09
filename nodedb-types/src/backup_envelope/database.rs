// SPDX-License-Identifier: Apache-2.0

//! A database backup: one encrypted envelope whose sections are whole tenant
//! envelopes.
//!
//! The outer envelope's `meta.tenant_id` is [`DATABASE_BACKUP_TENANT`]. Its
//! first section, [`SECTION_ORIGIN_DATABASE_MANIFEST`], names the database and
//! lists its tenants. Every other section's `origin_node_id` is a tenant id,
//! and its body is that tenant's envelope, covering this database only. The
//! outer authentication tag covers the whole set, so a dropped tenant fails
//! the parse.

/// `meta.tenant_id` of a database backup's outer envelope.
pub const DATABASE_BACKUP_TENANT: u64 = u64::MAX;

/// Section carrying a database backup's [`DatabaseBackupManifest`].
pub const SECTION_ORIGIN_DATABASE_MANIFEST: u64 = 0xFFFF_FFFF_FFFF_FFE0;

/// What a database backup holds.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct DatabaseBackupManifest {
    /// Name of the backed-up database. A restore targets the same name.
    pub database: String,
    /// HLC wall time, in nanoseconds, of the one consistent cut every tenant
    /// was captured at. Every row in the backup committed at or below it.
    pub cut_hlc: u64,
    /// Every tenant with a section, in section order.
    pub tenants: Vec<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup_envelope::types::{read2, read4};
    use crate::backup_envelope::{
        DEFAULT_MAX_TOTAL_BYTES, EnvelopeError, EnvelopeMeta, EnvelopeWriter, HEADER_LEN,
        TRAILER_LEN, parse_encrypted,
    };

    const KEK: [u8; 32] = [0x6Cu8; 32];

    fn recompute_crcs(bytes: &mut [u8]) {
        let header_crc = crc32c::crc32c(&bytes[..48]);
        bytes[48..52].copy_from_slice(&header_crc.to_le_bytes());
        let trailer_start = bytes.len() - TRAILER_LEN;
        let trailer_crc = crc32c::crc32c(&bytes[..trailer_start]);
        bytes[trailer_start..].copy_from_slice(&trailer_crc.to_le_bytes());
    }

    fn section_ranges(bytes: &[u8]) -> Vec<(usize, usize)> {
        let section_count = u16::from_le_bytes(read2(&bytes[40..42]));
        let mut cursor = HEADER_LEN + 68;
        let mut ranges = Vec::with_capacity(section_count as usize);
        for _ in 0..section_count {
            let ct_len = u32::from_le_bytes(read4(&bytes[cursor + 8..cursor + 12])) as usize;
            let end = cursor + 28 + ct_len;
            ranges.push((cursor, end));
            cursor = end;
        }
        ranges
    }

    fn sample_database_backup() -> Vec<u8> {
        let manifest = DatabaseBackupManifest {
            database: "sales".into(),
            cut_hlc: 555,
            tenants: vec![10, 20],
        };
        let mut writer = EnvelopeWriter::new(EnvelopeMeta {
            tenant_id: DATABASE_BACKUP_TENANT,
            source_vshard_count: 64,
            hash_seed: 0,
            snapshot_watermark: 555,
        });
        writer
            .push_section(
                SECTION_ORIGIN_DATABASE_MANIFEST,
                zerompk::to_msgpack_vec(&manifest).expect("manifest"),
            )
            .expect("push manifest");
        for tid in [10u64, 20u64] {
            let mut inner = EnvelopeWriter::new(EnvelopeMeta {
                tenant_id: tid,
                source_vshard_count: 64,
                hash_seed: 0,
                snapshot_watermark: 555,
            });
            inner
                .push_section(1, format!("tenant-{tid}").into_bytes())
                .expect("inner section");
            writer
                .push_section(tid, inner.finalize_encrypted(&KEK).expect("inner enc"))
                .expect("push tenant");
        }
        writer.finalize_encrypted(&KEK).expect("outer enc")
    }

    #[test]
    fn database_backup_envelope_authenticates_manifest_and_tenants() {
        let orig = sample_database_backup();
        let env = parse_encrypted(&orig, DEFAULT_MAX_TOTAL_BYTES, &KEK).expect("valid parse");
        assert_eq!(env.meta.tenant_id, DATABASE_BACKUP_TENANT);
        assert_eq!(env.sections.len(), 3);
        assert_eq!(
            env.sections[0].origin_node_id,
            SECTION_ORIGIN_DATABASE_MANIFEST
        );
        assert_eq!(env.sections[1].origin_node_id, 10);
        assert_eq!(env.sections[2].origin_node_id, 20);

        let ranges = section_ranges(&orig);
        let tail_start = ranges[2].1;

        // Dropping tenant 20 (with section_count decremented) must fail.
        let mut dropped = Vec::new();
        dropped.extend_from_slice(&orig[..ranges[2].0]);
        dropped.extend_from_slice(&orig[tail_start..]);
        dropped[40..42].copy_from_slice(&2u16.to_le_bytes());
        recompute_crcs(&mut dropped);
        assert_eq!(
            parse_encrypted(&dropped, DEFAULT_MAX_TOTAL_BYTES, &KEK).unwrap_err(),
            EnvelopeError::DecryptionFailed
        );

        // Reordering tenants 10 and 20 must fail.
        let mut reordered = Vec::new();
        reordered.extend_from_slice(&orig[..ranges[1].0]);
        reordered.extend_from_slice(&orig[ranges[2].0..ranges[2].1]);
        reordered.extend_from_slice(&orig[ranges[1].0..ranges[1].1]);
        reordered.extend_from_slice(&orig[tail_start..]);
        recompute_crcs(&mut reordered);
        assert_eq!(
            parse_encrypted(&reordered, DEFAULT_MAX_TOTAL_BYTES, &KEK).unwrap_err(),
            EnvelopeError::DecryptionFailed
        );

        // Tampering tenant origin_node_id must fail.
        let mut bad_tenant = orig.clone();
        bad_tenant[ranges[1].0..ranges[1].0 + 8].copy_from_slice(&99u64.to_le_bytes());
        recompute_crcs(&mut bad_tenant);
        assert_eq!(
            parse_encrypted(&bad_tenant, DEFAULT_MAX_TOTAL_BYTES, &KEK).unwrap_err(),
            EnvelopeError::DecryptionFailed
        );

        // Tampering outer cut watermark must fail.
        let mut bad_meta = orig;
        bad_meta[32..40].copy_from_slice(&999u64.to_le_bytes());
        recompute_crcs(&mut bad_meta);
        assert_eq!(
            parse_encrypted(&bad_meta, DEFAULT_MAX_TOTAL_BYTES, &KEK).unwrap_err(),
            EnvelopeError::DecryptionFailed
        );
    }
}
