// SPDX-License-Identifier: BUSL-1.1

//! CSPRNG-backed identifier generation for security-bearing tokens.
//!
//! Used for session handles (`nds_…`), session IDs (`s_…`), and any other
//! opaque identifier whose confidentiality matters. The output carries
//! 128 bits of OS-random entropy, hex-encoded, with a caller-chosen tag
//! prefix for log grepability.
//!
//! **Never** roll a new identifier generator elsewhere — every
//! security-sensitive ID in this crate MUST call `generate_tagged_random_hex`.
//! Timestamp + counter schemes are forbidden here: they leak server state
//! and enable enumeration.

/// Size in bytes of the random payload (128 bits).
const RANDOM_BYTES: usize = 16;

/// Generate a tagged, 128-bit CSPRNG-random hex identifier.
///
/// Output format: `<prefix><32 hex chars>`. The prefix is preserved
/// verbatim — include any trailing underscore the caller wants.
///
/// Example: `generate_tagged_random_hex("nds_")` →
/// `Ok("nds_3f2a81c9e4d5b6a70f8e1d2c3b4a5968")`.
///
/// Returns an error when the OS random source fails.
pub fn generate_tagged_random_hex(prefix: &str) -> crate::Result<String> {
    let mut bytes = [0u8; RANDOM_BYTES];
    getrandom::fill(&mut bytes).map_err(|e| crate::Error::Internal {
        detail: format!("OS random source failed generating a tagged identifier: {e}"),
    })?;
    Ok(format!("{prefix}{}", hex::encode(bytes)))
}

#[cfg(test)]
#[path = "random_tests.rs"]
mod tests;
