// SPDX-License-Identifier: BUSL-1.1

//! JWK (JSON Web Key) parsing and verification key abstraction.
//!
//! Parses JWKS JSON responses into `VerificationKey` values that can
//! verify JWT signatures. Supports RSA (RS256) and EC (ES256, ES384).

use crate::control::security::util::base64_url_decode;

/// A parsed verification key extracted from a JWK.
#[derive(Debug, Clone)]
pub struct VerificationKey {
    /// Key ID (`kid` claim in JWK and JWT header).
    pub kid: String,
    /// Algorithm this key is intended for (`alg` field in JWK).
    pub algorithm: String,
    /// The actual key material.
    pub key_type: KeyType,
}

/// Key material for signature verification.
#[derive(Debug, Clone)]
pub enum KeyType {
    /// RSA public key (DER-encoded PKCS#8).
    Rsa(Vec<u8>),
    /// P-256 public key (SEC1 uncompressed point).
    EcP256(Vec<u8>),
    /// P-384 public key (SEC1 uncompressed point).
    EcP384(Vec<u8>),
}

/// A JWKS response: `{"keys": [...]}`.
#[derive(Debug, serde::Deserialize)]
pub struct JwksResponse {
    pub keys: Vec<JwkEntry>,
}

/// A single JWK entry from the JWKS `keys` array.
#[derive(Debug, serde::Deserialize)]
pub struct JwkEntry {
    /// Key type: "RSA" or "EC".
    pub kty: String,
    /// Key ID.
    #[serde(default)]
    pub kid: String,
    /// Algorithm hint.
    #[serde(default)]
    pub alg: String,
    /// Key use: "sig" for signature verification.
    #[serde(default, rename = "use")]
    pub key_use: String,

    // RSA fields.
    #[serde(default)]
    pub n: String,
    #[serde(default)]
    pub e: String,

    // EC fields.
    #[serde(default)]
    pub crv: String,
    #[serde(default)]
    pub x: String,
    #[serde(default)]
    pub y: String,
}

/// Parse a JWK entry into a `VerificationKey`.
///
/// Returns `None` for keys that aren't signature keys (e.g., `use: "enc"`)
/// or use unsupported algorithms.
pub fn parse_jwk(entry: &JwkEntry) -> Option<VerificationKey> {
    // Skip non-signature keys.
    if !entry.key_use.is_empty() && entry.key_use != "sig" {
        return None;
    }

    match entry.kty.as_str() {
        "RSA" => parse_rsa_jwk(entry),
        "EC" => parse_ec_jwk(entry),
        _ => None,
    }
}

/// Parse an RSA JWK into a DER-encoded public key.
fn parse_rsa_jwk(entry: &JwkEntry) -> Option<VerificationKey> {
    let n_bytes = base64_url_decode(&entry.n)?;
    let e_bytes = base64_url_decode(&entry.e)?;

    // Build DER-encoded RSA public key (PKCS#1 RSAPublicKey).
    // ASN.1: SEQUENCE { INTEGER n, INTEGER e }
    let n_der = to_der_integer(&n_bytes);
    let e_der = to_der_integer(&e_bytes);

    let mut seq_content = Vec::new();
    seq_content.extend_from_slice(&n_der);
    seq_content.extend_from_slice(&e_der);

    let mut pkcs1_der = Vec::new();
    pkcs1_der.push(0x30); // SEQUENCE tag
    encode_der_length(&mut pkcs1_der, seq_content.len());
    pkcs1_der.extend_from_slice(&seq_content);

    let alg = if entry.alg.is_empty() {
        "RS256".to_string()
    } else {
        entry.alg.clone()
    };

    Some(VerificationKey {
        kid: entry.kid.clone(),
        algorithm: alg,
        key_type: KeyType::Rsa(pkcs1_der),
    })
}

/// Parse an EC JWK (P-256 or P-384) into SEC1 uncompressed point.
fn parse_ec_jwk(entry: &JwkEntry) -> Option<VerificationKey> {
    let x_bytes = base64_url_decode(&entry.x)?;
    let y_bytes = base64_url_decode(&entry.y)?;

    // SEC1 uncompressed point: 0x04 || x || y
    let mut point = Vec::with_capacity(1 + x_bytes.len() + y_bytes.len());
    point.push(0x04);
    point.extend_from_slice(&x_bytes);
    point.extend_from_slice(&y_bytes);

    let (key_type, default_alg) = match entry.crv.as_str() {
        "P-256" => (KeyType::EcP256(point), "ES256"),
        "P-384" => (KeyType::EcP384(point), "ES384"),
        _ => return None,
    };

    let alg = if entry.alg.is_empty() {
        default_alg.to_string()
    } else {
        entry.alg.clone()
    };

    Some(VerificationKey {
        kid: entry.kid.clone(),
        algorithm: alg,
        key_type,
    })
}

/// Verify a JWT signature using a `VerificationKey`.
///
/// `signing_input` is `header.payload` (the part that was signed).
/// `signature` is the raw decoded signature bytes.
pub fn verify_signature(key: &VerificationKey, signing_input: &[u8], signature: &[u8]) -> bool {
    match &key.key_type {
        KeyType::Rsa(der) => verify_rsa_sha256(der, signing_input, signature),
        KeyType::EcP256(point) => verify_ec_p256(point, signing_input, signature),
        KeyType::EcP384(point) => verify_ec_p384(point, signing_input, signature),
    }
}

/// RSA-SHA256 (RS256) verification.
fn verify_rsa_sha256(pkcs1_der: &[u8], message: &[u8], signature: &[u8]) -> bool {
    use rsa::Pkcs1v15Sign;

    // Try PKCS#1 first (what we build from JWK n,e), then PKCS#8.
    let rsa_key = if let Ok(key) =
        <rsa::PublicKey as rsa::pkcs1::DecodeRsaPublicKey>::from_pkcs1_der(pkcs1_der)
    {
        key
    } else if let Ok(key) =
        <rsa::PublicKey as rsa::pkcs8::DecodePublicKey>::from_public_key_der(pkcs1_der)
    {
        key
    } else {
        return false;
    };

    let digest = {
        use sha2_011::Digest;
        sha2_011::Sha256::digest(message)
    };
    let scheme = Pkcs1v15Sign::new::<sha2_011::Sha256>();
    rsa_key.verify(scheme, &digest, signature).is_ok()
}

/// ES256 (P-256 + SHA-256) verification.
fn verify_ec_p256(sec1_point: &[u8], message: &[u8], signature: &[u8]) -> bool {
    use p256::ecdsa::{Signature, VerifyingKey, signature::Verifier};

    let vk = match VerifyingKey::from_sec1_bytes(sec1_point) {
        Ok(k) => k,
        Err(_) => return false,
    };

    // JWT ES256 signatures are raw r||s (32+32 = 64 bytes), not DER.
    let sig = match Signature::from_slice(signature) {
        Ok(s) => s,
        Err(_) => return false,
    };

    vk.verify(message, &sig).is_ok()
}

/// ES384 (P-384 + SHA-384) verification.
fn verify_ec_p384(sec1_point: &[u8], message: &[u8], signature: &[u8]) -> bool {
    use p384::ecdsa::{Signature, VerifyingKey, signature::Verifier};

    let vk = match VerifyingKey::from_sec1_bytes(sec1_point) {
        Ok(k) => k,
        Err(_) => return false,
    };

    // JWT ES384 signatures are raw r||s (48+48 = 96 bytes).
    let sig = match Signature::from_slice(signature) {
        Ok(s) => s,
        Err(_) => return false,
    };

    vk.verify(message, &sig).is_ok()
}

// ── Helpers ─────────────────────────────────────────────────────────────

/// Encode a byte slice as a DER INTEGER.
fn to_der_integer(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(0x02); // INTEGER tag

    // If high bit set, prepend 0x00 to keep positive.
    let needs_pad = !bytes.is_empty() && (bytes[0] & 0x80) != 0;
    let len = bytes.len() + if needs_pad { 1 } else { 0 };
    encode_der_length(&mut out, len);
    if needs_pad {
        out.push(0x00);
    }
    out.extend_from_slice(bytes);
    out
}

/// Encode a DER length.
fn encode_der_length(out: &mut Vec<u8>, len: usize) {
    if len < 0x80 {
        out.push(len as u8);
    } else if len <= 0xFF {
        out.push(0x81);
        out.push(len as u8);
    } else {
        out.push(0x82);
        out.push((len >> 8) as u8);
        out.push(len as u8);
    }
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
