use super::*;

#[test]
fn parse_rsa_jwk_entry() {
    let entry = JwkEntry {
        kty: "RSA".into(),
        kid: "rsa-key-1".into(),
        alg: "RS256".into(),
        key_use: "sig".into(),
        // Minimal RSA key components (not a real key, just structure test).
        n: "0vx7agoebGcQSuuPiLJXZptN9nndrQmbXEps2aiAFbWhM78LhWx4cbbfAAtVT86zwu1RK7aPFFxuhDR1L6tSoc_BJECPebWKRXjBZCiFV4n3oknjhMstn64tZ_2W-5JsGY4Hc5n9yBXArwl93lqt7_RN5w6Cf0h4QyQ5v-65YGjQR0_FDW2QvzqY368QQMicAtaSqzs8KJZgnYb9c7d0zgdAZHzu6qMQvRL5hajrn1n91CbOpbISD08qNLyrdkt-bFTWhAI4vMQFh6WeZu0fM4lFd2NcRwr3XPksINHaQ-G_xBniIqbw0Ls1jF44-csFCur-kEgU8awapJzKnqDKgw".into(),
        e: "AQAB".into(),
        crv: String::new(),
        x: String::new(),
        y: String::new(),
    };

    let key = parse_jwk(&entry).unwrap();
    assert_eq!(key.kid, "rsa-key-1");
    assert_eq!(key.algorithm, "RS256");
    assert!(matches!(key.key_type, KeyType::Rsa(_)));
}

#[test]
fn parse_ec_p256_jwk_entry() {
    let entry = JwkEntry {
        kty: "EC".into(),
        kid: "ec-key-1".into(),
        alg: "ES256".into(),
        key_use: "sig".into(),
        n: String::new(),
        e: String::new(),
        crv: "P-256".into(),
        // Example P-256 coordinates (32 bytes each, base64url).
        x: "f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU".into(),
        y: "x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0".into(),
    };

    let key = parse_jwk(&entry).unwrap();
    assert_eq!(key.kid, "ec-key-1");
    assert_eq!(key.algorithm, "ES256");
    assert!(matches!(key.key_type, KeyType::EcP256(_)));
}

const SIGNING_INPUT: &[u8] = b"eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0";

fn ec_key(key_type: KeyType, algorithm: &str) -> VerificationKey {
    VerificationKey {
        kid: "ec-key".into(),
        algorithm: algorithm.into(),
        key_type,
    }
}

#[test]
fn es256_signature_round_trip() {
    use p256::ecdsa::{Signature, SigningKey, signature::Signer};

    let signing = SigningKey::from_slice(&[7u8; 32]).unwrap();
    let point = signing.verifying_key().to_sec1_point(false);
    let key = ec_key(KeyType::EcP256(point.as_bytes().to_vec()), "ES256");
    let signature: Signature = signing.sign(SIGNING_INPUT);
    let raw = signature.to_bytes();

    assert!(verify_signature(&key, SIGNING_INPUT, &raw));
    assert!(!verify_signature(&key, b"tampered", &raw));
    let mut flipped = raw.to_vec();
    flipped[0] ^= 1;
    assert!(!verify_signature(&key, SIGNING_INPUT, &flipped));
    assert!(!verify_signature(&key, SIGNING_INPUT, &raw[..63]));
}

#[test]
fn es384_signature_round_trip() {
    use p384::ecdsa::{Signature, SigningKey, signature::Signer};

    let signing = SigningKey::from_slice(&[9u8; 48]).unwrap();
    let point = signing.verifying_key().to_sec1_point(false);
    let key = ec_key(KeyType::EcP384(point.as_bytes().to_vec()), "ES384");
    let signature: Signature = signing.sign(SIGNING_INPUT);
    let raw = signature.to_bytes();

    assert!(verify_signature(&key, SIGNING_INPUT, &raw));
    assert!(!verify_signature(&key, b"tampered", &raw));
    let mut flipped = raw.to_vec();
    flipped[0] ^= 1;
    assert!(!verify_signature(&key, SIGNING_INPUT, &flipped));
}

#[test]
fn ec_point_off_the_curve_is_refused() {
    let mut point = vec![0x04];
    point.extend_from_slice(&[1u8; 64]);
    let key = ec_key(KeyType::EcP256(point), "ES256");
    assert!(!verify_signature(&key, SIGNING_INPUT, &[1u8; 64]));
}

#[test]
fn skip_encryption_keys() {
    let entry = JwkEntry {
        kty: "RSA".into(),
        kid: "enc-key".into(),
        alg: "RSA-OAEP".into(),
        key_use: "enc".into(),
        n: "AQAB".into(),
        e: "AQAB".into(),
        crv: String::new(),
        x: String::new(),
        y: String::new(),
    };
    assert!(parse_jwk(&entry).is_none());
}

#[test]
fn skip_unknown_curve() {
    let entry = JwkEntry {
        kty: "EC".into(),
        kid: "ed-key".into(),
        alg: "EdDSA".into(),
        key_use: "sig".into(),
        n: String::new(),
        e: String::new(),
        crv: "Ed25519".into(),
        x: "abc".into(),
        y: "def".into(),
    };
    assert!(parse_jwk(&entry).is_none());
}
