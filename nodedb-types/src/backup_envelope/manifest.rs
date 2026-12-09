// SPDX-License-Identifier: Apache-2.0

//! Key derivation, per-section AAD, and manifest authentication for encrypted
//! backup envelopes.

use sha2::{Digest, Sha256};

use super::database::{DATABASE_BACKUP_TENANT, SECTION_ORIGIN_DATABASE_MANIFEST};
use super::types::{
    EnvelopeMeta, SECTION_ORIGIN_ARRAY_CATALOG, SECTION_ORIGIN_CATALOG_ROWS,
    SECTION_ORIGIN_DATABASES, SECTION_ORIGIN_INDEX_RECORDS, SECTION_ORIGIN_SOURCE_TOMBSTONES,
    SECTION_ORIGIN_SURROGATE_PK, SECTION_ORIGIN_VERIFICATION,
};

/// Flags byte (`header[5]`) marking an authenticated encrypted envelope.
pub(super) const ENCRYPTED_FORMAT_FLAGS: u8 = 0x01;

/// Length of the trailing HMAC-SHA256 manifest authentication tag.
pub(super) const MANIFEST_MAC_LEN: usize = 32;

const SHA256_BLOCK_LEN: usize = 64;
const DEK_AAD_DOMAIN: &[u8; 11] = b"NDBB-DEK-V1";
const SEC_AAD_DOMAIN: &[u8; 11] = b"NDBB-SEC-V1";
const MANIFEST_DOMAIN: &[u8; 16] = b"NDBB-MANIFEST-V1";
const SECTION_KEY_INFO: &[u8] = b"nodedb-backup-section-v1";
const MANIFEST_KEY_INFO: &[u8] = b"nodedb-backup-manifest-v1";

/// Semantic classification of an envelope section for AAD and manifest binding.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SectionKind {
    NodeData = 0x00,
    CatalogRows = 0x01,
    SourceTombstones = 0x02,
    SurrogatePk = 0x03,
    Databases = 0x04,
    Verification = 0x05,
    ArrayCatalog = 0x06,
    IndexRecords = 0x07,
    DatabaseManifest = 0x10,
    DatabaseTenantEnvelope = 0x11,
}

impl SectionKind {
    /// Classify a section from the envelope's metadata and section origin id.
    pub(super) fn classify(meta: &EnvelopeMeta, origin_node_id: u64) -> Self {
        if meta.tenant_id == DATABASE_BACKUP_TENANT {
            return match origin_node_id {
                SECTION_ORIGIN_DATABASE_MANIFEST => Self::DatabaseManifest,
                _ => Self::DatabaseTenantEnvelope,
            };
        }
        match origin_node_id {
            SECTION_ORIGIN_CATALOG_ROWS => Self::CatalogRows,
            SECTION_ORIGIN_SOURCE_TOMBSTONES => Self::SourceTombstones,
            SECTION_ORIGIN_SURROGATE_PK => Self::SurrogatePk,
            SECTION_ORIGIN_DATABASES => Self::Databases,
            SECTION_ORIGIN_VERIFICATION => Self::Verification,
            SECTION_ORIGIN_ARRAY_CATALOG => Self::ArrayCatalog,
            SECTION_ORIGIN_INDEX_RECORDS => Self::IndexRecords,
            SECTION_ORIGIN_DATABASE_MANIFEST => Self::DatabaseManifest,
            _ => Self::NodeData,
        }
    }
}

/// Streaming RFC 2104 HMAC-SHA256.
pub(super) struct HmacSha256 {
    inner: Sha256,
    opad: [u8; SHA256_BLOCK_LEN],
}

impl HmacSha256 {
    pub(super) fn new(key: &[u8]) -> Self {
        let mut key_block = [0u8; SHA256_BLOCK_LEN];
        if key.len() > SHA256_BLOCK_LEN {
            let digest = Sha256::digest(key);
            key_block[..32].copy_from_slice(&digest);
        } else {
            key_block[..key.len()].copy_from_slice(key);
        }
        let mut ipad = [0x36u8; SHA256_BLOCK_LEN];
        let mut opad = [0x5Cu8; SHA256_BLOCK_LEN];
        for ((ip, op), &kb) in ipad.iter_mut().zip(opad.iter_mut()).zip(&key_block) {
            *ip ^= kb;
            *op ^= kb;
        }
        let mut inner = Sha256::new();
        inner.update(ipad);
        Self { inner, opad }
    }

    pub(super) fn update(&mut self, data: &[u8]) {
        self.inner.update(data);
    }

    pub(super) fn finalize(self) -> [u8; 32] {
        let inner_hash = self.inner.finalize();
        let mut outer = Sha256::new();
        outer.update(self.opad);
        outer.update(inner_hash);
        outer.finalize().into()
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new(key);
    mac.update(data);
    mac.finalize()
}

fn hkdf_expand_32(prk: &[u8; 32], info: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new(prk);
    mac.update(info);
    mac.update(&[0x01]);
    mac.finalize()
}

/// Derive independent section-encryption and manifest-authentication keys from
/// `dek` and the 48-byte header prefix using RFC 5869 HKDF-SHA256.
pub(super) fn derive_envelope_keys(
    dek: &[u8; 32],
    header_prefix: &[u8; 48],
) -> ([u8; 32], [u8; 32]) {
    let prk = hmac_sha256(header_prefix, dek);
    let section_key = hkdf_expand_32(&prk, SECTION_KEY_INFO);
    let manifest_key = hkdf_expand_32(&prk, MANIFEST_KEY_INFO);
    (section_key, manifest_key)
}

/// Constant-time equality over equal-length byte slices.
pub(super) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    std::hint::black_box(diff) == 0
}

/// AAD binding the wrapped DEK to the envelope header and KEK fingerprint.
pub(super) fn build_dek_aad(header_prefix: &[u8; 48], kek_fingerprint: &[u8; 8]) -> [u8; 67] {
    let mut aad = [0u8; 67];
    aad[..11].copy_from_slice(DEK_AAD_DOMAIN);
    aad[11..59].copy_from_slice(header_prefix);
    aad[59..67].copy_from_slice(kek_fingerprint);
    aad
}

/// Per-section AAD binding envelope metadata, section index, origin id, and
/// semantic section kind.
pub(super) fn build_section_aad(
    header_prefix: &[u8; 48],
    section_index: u16,
    origin_node_id: u64,
    kind: SectionKind,
) -> [u8; 70] {
    let mut aad = [0u8; 70];
    aad[..11].copy_from_slice(SEC_AAD_DOMAIN);
    aad[11..59].copy_from_slice(header_prefix);
    aad[59..61].copy_from_slice(&section_index.to_le_bytes());
    aad[61..69].copy_from_slice(&origin_node_id.to_le_bytes());
    aad[69] = kind as u8;
    aad
}

/// View of one encrypted section fed into [`compute_manifest_mac`].
pub(super) struct SectionAuthView<'a> {
    pub origin_node_id: u64,
    pub nonce: &'a [u8; 12],
    pub ciphertext: &'a [u8],
}

/// Authenticate the full envelope header, crypto block, section count, and
/// ordered section frames under `manifest_key`.
pub(super) fn compute_manifest_mac<'a>(
    manifest_key: &[u8; 32],
    meta: &EnvelopeMeta,
    header_prefix: &[u8; 48],
    crypto_block: &[u8],
    section_count: u16,
    sections: impl IntoIterator<Item = SectionAuthView<'a>>,
) -> [u8; MANIFEST_MAC_LEN] {
    let mut mac = HmacSha256::new(manifest_key);
    mac.update(MANIFEST_DOMAIN);
    mac.update(header_prefix);
    mac.update(crypto_block);
    mac.update(&section_count.to_le_bytes());
    for (idx, sec) in sections.into_iter().enumerate() {
        let kind = SectionKind::classify(meta, sec.origin_node_id) as u8;
        let tag_start = sec.ciphertext.len().saturating_sub(16);
        mac.update(&(idx as u16).to_le_bytes());
        mac.update(&sec.origin_node_id.to_le_bytes());
        mac.update(&[kind]);
        mac.update(&(sec.ciphertext.len() as u32).to_le_bytes());
        mac.update(sec.nonce);
        mac.update(&sec.ciphertext[tag_start..]);
        mac.update(sec.ciphertext);
    }
    mac.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 4231 Test Case 2 ("what do ya want for nothing?").
    #[test]
    fn hmac_sha256_matches_rfc4231_tc2() {
        let tag = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(tag),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    /// RFC 5869 Appendix A.1 (first 32 bytes of OKM for SHA-256).
    #[test]
    fn hkdf_sha256_matches_rfc5869_tc1() {
        let ikm = [0x0bu8; 22];
        let salt = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
        ];
        let info = [0xf0, 0xf1, 0xf2, 0xf3, 0xf4, 0xf5, 0xf6, 0xf7, 0xf8, 0xf9];
        let prk = hmac_sha256(&salt, &ikm);
        assert_eq!(
            hex::encode(prk),
            "077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5"
        );
        let okm = hkdf_expand_32(&prk, &info);
        assert_eq!(
            hex::encode(okm),
            "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
        );
    }

    #[test]
    fn derived_keys_are_distinct_and_constant_time_eq_works() {
        let dek = [0x42u8; 32];
        let header = [0x11u8; 48];
        let (sec_key, mac_key) = derive_envelope_keys(&dek, &header);
        assert_ne!(sec_key, mac_key);
        assert_ne!(sec_key, dek);
        assert_ne!(mac_key, dek);
        assert!(ct_eq(&sec_key, &sec_key));
        assert!(!ct_eq(&sec_key, &mac_key));
        assert!(!ct_eq(&sec_key, &sec_key[..31]));
    }

    #[test]
    fn section_kind_distinguishes_database_and_tenant_sentinels() {
        let tenant_meta = EnvelopeMeta {
            tenant_id: 7,
            source_vshard_count: 16,
            hash_seed: 0,
            snapshot_watermark: 1,
        };
        assert_eq!(
            SectionKind::classify(&tenant_meta, 3),
            SectionKind::NodeData
        );
        assert_eq!(
            SectionKind::classify(&tenant_meta, SECTION_ORIGIN_CATALOG_ROWS),
            SectionKind::CatalogRows
        );
        assert_eq!(
            SectionKind::classify(&tenant_meta, SECTION_ORIGIN_VERIFICATION),
            SectionKind::Verification
        );

        let db_meta = EnvelopeMeta {
            tenant_id: DATABASE_BACKUP_TENANT,
            ..tenant_meta
        };
        assert_eq!(
            SectionKind::classify(&db_meta, SECTION_ORIGIN_DATABASE_MANIFEST),
            SectionKind::DatabaseManifest
        );
        assert_eq!(
            SectionKind::classify(&db_meta, 7),
            SectionKind::DatabaseTenantEnvelope
        );
    }
}
