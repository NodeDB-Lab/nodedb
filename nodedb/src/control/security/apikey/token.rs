// SPDX-License-Identifier: BUSL-1.1

//! Token primitives — generation, hashing, parsing.
//!
//! Public token format is documented on the parent module. This file owns the
//! crypto/encoding primitives so they can be tested in isolation and reused
//! between the in-memory cache (`store`) and the raft preparation path
//! (`store::prepare_key`).

use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;

pub(super) fn generate_key_id() -> crate::Result<String> {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).map_err(|e| crate::Error::Internal {
        detail: format!("OS random source failed generating an API key id: {e}"),
    })?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

pub(super) fn generate_secret() -> crate::Result<String> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|e| crate::Error::Internal {
        detail: format!("OS random source failed generating an API key secret: {e}"),
    })?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes))
}

/// SHA-256 hash of an API key secret for storage.
///
/// API key secrets are high-entropy random tokens, so a fast cryptographic
/// hash (without key stretching) is appropriate — unlike passwords which
/// require Argon2id.
pub(super) fn hash_secret(secret: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher.finalize().to_vec()
}

/// Parse and validate a `ndb_<key_id>.<secret>` token.
///
/// Returns `(key_id_str, secret_str)` only if:
/// - The `ndb_` prefix is present.
/// - Exactly one `.` separator follows (not in base64url alphabet → unambiguous).
/// - Both halves decode cleanly as base64url-no-pad.
/// - key_id decodes to exactly 8 bytes; secret decodes to exactly 32 bytes.
pub(super) fn parse_token(token: &str) -> Option<(&str, &str)> {
    let body = token.strip_prefix("ndb_")?;
    let dot_pos = body.find('.')?;
    if dot_pos == 0 || dot_pos == body.len() - 1 {
        return None;
    }
    let key_id = &body[..dot_pos];
    let secret = &body[dot_pos + 1..];

    // Validate key_id: must decode to exactly 8 bytes.
    let key_id_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(key_id)
        .ok()?;
    if key_id_bytes.len() != 8 {
        return None;
    }

    // Validate secret: must decode to exactly 32 bytes.
    let secret_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(secret)
        .ok()?;
    if secret_bytes.len() != 32 {
        return None;
    }

    Some((key_id, secret))
}

pub(super) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(super) fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
#[path = "token_tests.rs"]
mod tests;
