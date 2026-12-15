// SPDX-License-Identifier: Apache-2.0

//! Per-backup DEK + KEK wrapping and authenticated manifest framing for
//! encrypted backup envelopes.
//!
//! ## Wire layout after the 52-byte HEADER (version = [`VERSION`], `header[5]` = 0x01):
//!
//! ```text
//! ┌─ CRYPTO BLOCK (68 bytes) ──────────────────────────────────────────────┐
//! │ kek_fingerprint : [u8; 8]   first 8 bytes of SHA-256(KEK)             │
//! │ dek_nonce       : [u8; 12]  AES-256-GCM nonce for DEK wrapping        │
//! │ wrapped_dek     : [u8; 48]  AES-256-GCM(KEK, dek_nonce, DEK, aad)    │
//! │                             = 32-byte ciphertext + 16-byte tag        │
//! └────────────────────────────────────────────────────────────────────────┘
//! ┌─ ENCRYPTED SECTION × section_cnt ──────────────────────────────────────┐
//! │ origin_node_id  : u64                                                  │
//! │ body_len        : u64  (length of ciphertext, i.e. plaintext + 16 tag) │
//! │ section_nonce   : [u8; 12]  fresh random nonce per section             │
//! │ encrypted_body  : body_len bytes  (AES-256-GCM ciphertext + tag, aad)  │
//! │ body_crc        : u32  (crc32c of the ciphertext — wire error only)    │
//! └────────────────────────────────────────────────────────────────────────┘
//! ┌─ MANIFEST MAC (32 bytes) ───────────────────────────────────────────────┐
//! │ manifest_mac : [u8; 32]  HMAC-SHA256 over header, crypto block, and    │
//! │                          ordered section framing under HKDF(DEK)       │
//! └─────────────────────────────────────────────────────────────────────────┘
//! ┌─ TRAILER (4 bytes) ─────────────────────────────────────────────────────┐
//! │ trailer_crc : u32  (crc32c over everything preceding this field)       │
//! └─────────────────────────────────────────────────────────────────────────┘
//! ```
//!
//! ### Authentication bindings
//!
//! - DEK wrapping binds the 48-byte header prefix and KEK fingerprint as AAD.
//! - HKDF-SHA256 derives independent section-encryption and manifest-MAC keys
//!   from the DEK and header prefix.
//! - Each section's AES-256-GCM binds `(header_prefix, section_index,
//!   origin_node_id, section_kind)` as AAD.
//! - The trailing manifest MAC authenticates the header, crypto block, section
//!   count, and every section's order, origin id, kind, nonce, and tag before
//!   any section plaintext is decrypted.

use aes_gcm::Aes256Gcm;
// aes-gcm 0.10 still re-exports `generic_array` 0.14 even though that crate's
// types are now marked deprecated in favour of generic-array 1.x. Upgrading is
// gated on aes-gcm itself shipping a release on generic-array 1.x; until then
// allow the deprecation locally rather than spamming the build log.
#[allow(deprecated)]
use aes_gcm::aead::generic_array::GenericArray;
use aes_gcm::aead::{Aead, KeyInit, Payload};
use sha2::{Digest, Sha256};

use super::manifest::{
    ENCRYPTED_FORMAT_FLAGS, MANIFEST_MAC_LEN, SectionAuthView, SectionKind, build_dek_aad,
    build_section_aad, compute_manifest_mac, ct_eq, derive_envelope_keys,
};
use super::types::{Envelope, EnvelopeError, EnvelopeMeta, Section, read2, read4, read8};
use super::types::{HEADER_LEN, MAGIC, TRAILER_LEN, VERSION};
use super::write::{EnvelopeWriter, write_header_with_flags};

/// Size of the crypto block inserted after the header in encrypted envelopes.
///
/// Layout: kek_fingerprint(8) + dek_nonce(12) + wrapped_dek(48) = 68 bytes.
const CRYPTO_BLOCK_LEN: usize = 68;

/// Per-section overhead in an encrypted envelope:
/// origin(8) + body_len(8) + section_nonce(12) + body_crc(4) = 32 bytes.
/// (The body itself is `plaintext_len + 16` due to the AES-GCM tag.)
const ENC_SECTION_OVERHEAD: usize = 32;

/// Framed encrypted section borrowed from the input buffer during parse.
struct EncryptedFrame<'a> {
    origin_node_id: u64,
    nonce: [u8; 12],
    ciphertext: &'a [u8],
}

// ── KEK fingerprint ──────────────────────────────────────────────────────────

/// Compute the 8-byte KEK fingerprint: first 8 bytes of SHA-256(kek).
fn kek_fingerprint(kek: &[u8; 32]) -> [u8; 8] {
    let hash = Sha256::digest(kek.as_slice());
    let mut fp = [0u8; 8];
    fp.copy_from_slice(&hash[..8]);
    fp
}

// ── random helpers ───────────────────────────────────────────────────────────

fn random_bytes<const N: usize>() -> Result<[u8; N], EnvelopeError> {
    let mut buf = [0u8; N];
    getrandom::fill(&mut buf).map_err(|e| EnvelopeError::RandomFailure(e.to_string()))?;
    Ok(buf)
}

// ── AES-256-GCM helpers ──────────────────────────────────────────────────────

#[allow(deprecated)]
fn aes_encrypt_aad(
    key_bytes: &[u8; 32],
    nonce_bytes: &[u8; 12],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let key = GenericArray::from(*key_bytes);
    let cipher = Aes256Gcm::new(&key);
    let nonce = GenericArray::from(*nonce_bytes);
    cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| EnvelopeError::EncryptionFailed)
}

#[allow(deprecated)]
fn aes_decrypt_aad(
    key_bytes: &[u8; 32],
    nonce_bytes: &[u8; 12],
    aad: &[u8],
    ciphertext: &[u8],
) -> Result<Vec<u8>, EnvelopeError> {
    let key = GenericArray::from(*key_bytes);
    let cipher = Aes256Gcm::new(&key);
    let nonce = GenericArray::from(*nonce_bytes);
    cipher
        .decrypt(
            &nonce,
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| EnvelopeError::DecryptionFailed)
}

// ── EnvelopeWriter extension ─────────────────────────────────────────────────

impl EnvelopeWriter {
    /// Finalize with encryption. Produces an encrypted envelope of [`VERSION`].
    ///
    /// - Generates a random 32-byte DEK via `getrandom`.
    /// - Wraps the DEK with the KEK using AES-256-GCM with header AAD.
    /// - Derives independent section and manifest keys from the DEK via HKDF.
    /// - Encrypts each section body with per-section AAD binding envelope
    ///   metadata, section index, origin id, and section kind.
    /// - Appends an HMAC-SHA256 manifest tag authenticating the full envelope.
    pub fn finalize_encrypted(self, kek: &[u8; 32]) -> Result<Vec<u8>, EnvelopeError> {
        let section_count = u16::try_from(self.sections.len())
            .map_err(|_| EnvelopeError::TooManySections(u16::MAX))?;

        let mut header_bytes = Vec::with_capacity(HEADER_LEN);
        write_header_with_flags(
            &mut header_bytes,
            &self.meta,
            section_count,
            VERSION,
            ENCRYPTED_FORMAT_FLAGS,
        );
        let mut header_prefix = [0u8; 48];
        header_prefix.copy_from_slice(&header_bytes[..48]);

        // Generate a fresh DEK for this backup.
        let dek: [u8; 32] = random_bytes()?;
        let fingerprint = kek_fingerprint(kek);
        let dek_nonce: [u8; 12] = random_bytes()?;
        let dek_aad = build_dek_aad(&header_prefix, &fingerprint);
        let wrapped_dek = aes_encrypt_aad(kek, &dek_nonce, &dek_aad, &dek)?;
        debug_assert_eq!(wrapped_dek.len(), 48);

        let (section_key, manifest_key) = derive_envelope_keys(&dek, &header_prefix);

        // Encrypt all section bodies with per-section AAD.
        let mut enc_sections: Vec<(u64, [u8; 12], Vec<u8>)> =
            Vec::with_capacity(self.sections.len());
        for (idx, section) in self.sections.iter().enumerate() {
            let nonce: [u8; 12] = random_bytes()?;
            let kind = SectionKind::classify(&self.meta, section.origin_node_id);
            let aad = build_section_aad(&header_prefix, idx as u16, section.origin_node_id, kind);
            let ciphertext = aes_encrypt_aad(&section_key, &nonce, &aad, &section.body)?;
            enc_sections.push((section.origin_node_id, nonce, ciphertext));
        }

        // Compute total size.
        let mut total_size = HEADER_LEN + CRYPTO_BLOCK_LEN + MANIFEST_MAC_LEN + TRAILER_LEN;
        for (_, _, ct) in &enc_sections {
            total_size += ENC_SECTION_OVERHEAD + ct.len();
        }

        let mut out = Vec::with_capacity(total_size);
        out.extend_from_slice(&header_bytes);

        // Crypto block.
        let cb_start = out.len();
        out.extend_from_slice(&fingerprint);
        out.extend_from_slice(&dek_nonce);
        out.extend_from_slice(&wrapped_dek);
        let cb_end = out.len();

        // Encrypted sections.
        for (origin_node_id, nonce, ciphertext) in &enc_sections {
            out.extend_from_slice(&origin_node_id.to_le_bytes());
            out.extend_from_slice(&(ciphertext.len() as u64).to_le_bytes());
            out.extend_from_slice(nonce);
            out.extend_from_slice(ciphertext);
            let body_crc = crc32c::crc32c(ciphertext);
            out.extend_from_slice(&body_crc.to_le_bytes());
        }

        // Authenticated manifest trailer covering header, crypto block, and
        // ordered section frames.
        let manifest_mac = compute_manifest_mac(
            &manifest_key,
            &self.meta,
            &header_prefix,
            &out[cb_start..cb_end],
            section_count,
            enc_sections
                .iter()
                .map(|(origin, nonce, ct)| SectionAuthView {
                    origin_node_id: *origin,
                    nonce,
                    ciphertext: ct.as_slice(),
                }),
        );
        out.extend_from_slice(&manifest_mac);

        // Trailer CRC over everything emitted so far.
        let trailer_crc = crc32c::crc32c(&out);
        out.extend_from_slice(&trailer_crc.to_le_bytes());

        Ok(out)
    }
}

// ── Decryption ────────────────────────────────────────────────────────────────

/// Parse and decrypt an encrypted backup envelope ([`VERSION`] with crypto block).
///
/// Verifies the KEK fingerprint before attempting decryption, surfacing
/// [`EnvelopeError::WrongBackupKek`] when the presented key does not match
/// the one used at backup time. Authenticates the full manifest and every
/// section's metadata before decrypting section payloads, surfacing
/// [`EnvelopeError::DecryptionFailed`] on any tamper, reorder, or drop.
pub fn parse_encrypted(
    bytes: &[u8],
    max_total: u64,
    kek: &[u8; 32],
) -> Result<Envelope, EnvelopeError> {
    if bytes.len() as u64 > max_total {
        return Err(EnvelopeError::OverSizeTotal { cap: max_total });
    }

    let min_len = HEADER_LEN + CRYPTO_BLOCK_LEN + MANIFEST_MAC_LEN + TRAILER_LEN;
    if bytes.len() < min_len {
        return Err(EnvelopeError::Truncated);
    }

    // Header checks.
    let header_bytes = &bytes[..HEADER_LEN];
    if &header_bytes[0..4] != MAGIC {
        return Err(EnvelopeError::BadMagic);
    }
    let version = header_bytes[4];
    if version != VERSION {
        return Err(EnvelopeError::UnsupportedVersion(version));
    }

    // Validate header CRC.
    let claimed_header_crc = u32::from_le_bytes(read4(&header_bytes[48..52]));
    let actual_header_crc = crc32c::crc32c(&header_bytes[..48]);
    if claimed_header_crc != actual_header_crc {
        return Err(EnvelopeError::HeaderCrcMismatch);
    }

    // Require the encrypted format flag and zeroed reserved header bytes.
    if header_bytes[5] != ENCRYPTED_FORMAT_FLAGS
        || header_bytes[6..8] != [0u8; 2]
        || header_bytes[18..24] != [0u8; 6]
        || header_bytes[42..48] != [0u8; 6]
    {
        return Err(EnvelopeError::DecryptionFailed);
    }

    let mut header_prefix = [0u8; 48];
    header_prefix.copy_from_slice(&header_bytes[..48]);

    let meta = EnvelopeMeta {
        tenant_id: u64::from_le_bytes(read8(&header_bytes[8..16])),
        source_vshard_count: u16::from_le_bytes(read2(&header_bytes[16..18])),
        hash_seed: u64::from_le_bytes(read8(&header_bytes[24..32])),
        snapshot_watermark: u64::from_le_bytes(read8(&header_bytes[32..40])),
    };
    let section_count = u16::from_le_bytes(read2(&header_bytes[40..42]));

    let trailer_start = bytes.len() - TRAILER_LEN;
    let manifest_start = trailer_start - MANIFEST_MAC_LEN;
    let sections_start = HEADER_LEN + CRYPTO_BLOCK_LEN;

    // Ciphertext includes the mandatory AES-GCM authentication tag, so every
    // encrypted section consumes its fixed framing plus at least 16 bytes.
    let section_capacity = super::read::checked_section_capacity(
        section_count,
        manifest_start.saturating_sub(sections_start),
        ENC_SECTION_OVERHEAD + 16,
    )?;

    // Trailer CRC.
    let claimed_trailer_crc = u32::from_le_bytes(read4(&bytes[trailer_start..]));
    let actual_trailer_crc = crc32c::crc32c(&bytes[..trailer_start]);
    if claimed_trailer_crc != actual_trailer_crc {
        return Err(EnvelopeError::TrailerCrcMismatch);
    }

    // Crypto block immediately after header.
    let cb_start = HEADER_LEN;
    let cb = &bytes[cb_start..cb_start + CRYPTO_BLOCK_LEN];
    let stored_fingerprint = read8(&cb[0..8]);
    let mut dek_nonce = [0u8; 12];
    dek_nonce.copy_from_slice(&cb[8..20]);
    let wrapped_dek = &cb[20..68]; // 48 bytes

    // Verify fingerprint before any crypto work.
    let presented_fingerprint = kek_fingerprint(kek);
    if presented_fingerprint != stored_fingerprint {
        return Err(EnvelopeError::WrongBackupKek);
    }

    // Unwrap the DEK with header metadata and fingerprint bound as AAD.
    let dek_aad = build_dek_aad(&header_prefix, &stored_fingerprint);
    let dek_vec = aes_decrypt_aad(kek, &dek_nonce, &dek_aad, wrapped_dek)?;
    if dek_vec.len() != 32 {
        return Err(EnvelopeError::DecryptionFailed);
    }
    let mut dek = [0u8; 32];
    dek.copy_from_slice(&dek_vec);
    let (section_key, manifest_key) = derive_envelope_keys(&dek, &header_prefix);

    // Frame sections and verify per-section CRCs before checking the manifest.
    let mut cursor = sections_start;
    let mut frames: Vec<EncryptedFrame<'_>> = Vec::with_capacity(section_capacity);

    for _ in 0..section_count {
        if cursor + ENC_SECTION_OVERHEAD + 16 > manifest_start {
            return Err(EnvelopeError::Truncated);
        }
        let origin_node_id = u64::from_le_bytes(read8(&bytes[cursor..cursor + 8]));
        let ct_len_u64 = u64::from_le_bytes(read8(&bytes[cursor + 8..cursor + 16]));
        let ct_len = usize::try_from(ct_len_u64).map_err(|_| EnvelopeError::Truncated)?;
        if ct_len < 16 {
            return Err(EnvelopeError::Truncated);
        }
        let nonce_start = cursor + 16;
        let nonce_end = nonce_start + 12;
        let ct_start = nonce_end;
        let remaining = manifest_start - ct_start;
        if remaining < 4 || ct_len > remaining - 4 {
            return Err(EnvelopeError::Truncated);
        }
        let ct_end = ct_start + ct_len;
        let crc_end = ct_end + 4;

        // Verify ciphertext CRC (wire error detection, not authentication).
        let ciphertext = &bytes[ct_start..ct_end];
        let claimed_body_crc = u32::from_le_bytes(read4(&bytes[ct_end..crc_end]));
        if crc32c::crc32c(ciphertext) != claimed_body_crc {
            return Err(EnvelopeError::BodyCrcMismatch);
        }

        let mut section_nonce = [0u8; 12];
        section_nonce.copy_from_slice(&bytes[nonce_start..nonce_end]);
        frames.push(EncryptedFrame {
            origin_node_id,
            nonce: section_nonce,
            ciphertext,
        });
        cursor = crc_end;
    }

    if cursor != manifest_start {
        return Err(EnvelopeError::Truncated);
    }

    // Authenticate the full manifest before decrypting any section body.
    let expected_mac = compute_manifest_mac(
        &manifest_key,
        &meta,
        &header_prefix,
        cb,
        section_count,
        frames.iter().map(|f| SectionAuthView {
            origin_node_id: f.origin_node_id,
            nonce: &f.nonce,
            ciphertext: f.ciphertext,
        }),
    );
    if !ct_eq(&expected_mac, &bytes[manifest_start..trailer_start]) {
        return Err(EnvelopeError::DecryptionFailed);
    }

    // Decrypt every section with per-section AAD binding.
    let mut sections = Vec::with_capacity(section_capacity);
    for (idx, frame) in frames.iter().enumerate() {
        let kind = SectionKind::classify(&meta, frame.origin_node_id);
        let aad = build_section_aad(&header_prefix, idx as u16, frame.origin_node_id, kind);
        let plaintext = aes_decrypt_aad(&section_key, &frame.nonce, &aad, frame.ciphertext)?;
        sections.push(Section {
            origin_node_id: frame.origin_node_id,
            body: plaintext,
        });
    }

    Ok(Envelope { meta, sections })
}

// ── tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests;
