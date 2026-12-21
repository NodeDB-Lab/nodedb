use super::*;
use crate::control::security::identity::Role;

#[test]
fn decode_claims() {
    // A minimal JWT payload (base64url encoded).
    let payload =
        r#"{"sub":"alice","tenant_id":1,"roles":["readwrite"],"exp":9999999999,"user_id":42}"#;
    let claims: JwtClaims = sonic_rs::from_str(payload).unwrap();
    assert_eq!(claims.sub, "alice");
    assert_eq!(claims.tenant_id, 1);
    assert_eq!(claims.user_id, 42);
    assert_eq!(claims.roles, vec!["readwrite"]);
}

#[test]
fn malformed_token_rejected() {
    let validator = JwtValidator::new(JwtConfig::default());
    let result = validator.validate("not-a-jwt");
    assert_eq!(result.err(), Some(JwtError::MalformedToken));
}

#[test]
fn base64url_decode_works() {
    let encoded = base64_url_encode(b"hello world");
    let decoded = base64_url_decode(&encoded).unwrap();
    assert_eq!(decoded, b"hello world");
}

fn base64_url_encode(data: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
}

/// Bit length used for RSA keys generated in this test module.
/// Production validates whatever the operator configures; the
/// signing/verification logic doesn't care about strength, so we
/// use 1024 here to keep `RsaPrivateKey::new` from dominating the
/// test runtime. RSA-1024 keygen is ~10x faster than RSA-2048
/// without changing what these tests actually exercise.
const TEST_RSA_BITS: usize = 1024;

fn validate_rs256_payload(payload_json: &str) -> AuthenticatedIdentity {
    validate_rs256_payload_for_audience(payload_json, "").unwrap()
}

fn validate_rs256_payload_for_audience(
    payload_json: &str,
    expected_audience: &str,
) -> Result<AuthenticatedIdentity, JwtError> {
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};

    let mut rng = getrandom::SysRng;
    let private_key = rsa::PrivateKey::new(&mut rng, TEST_RSA_BITS).unwrap();
    let public_key = rsa::PublicKey::from(&private_key);
    let pub_der = {
        use rsa::pkcs8::EncodePublicKey;
        public_key.to_public_key_der().unwrap().as_ref().to_vec()
    };
    let header = base64_url_encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let payload = base64_url_encode(payload_json.as_bytes());
    let signing_input = format!("{header}.{payload}");
    let signing_key = SigningKey::<sha2_011::Sha256>::new(private_key);
    let signature: rsa::pkcs1v15::Signature = signing_key.sign(signing_input.as_bytes());
    let token = format!(
        "{signing_input}.{}",
        base64_url_encode(&signature.to_bytes())
    );
    let validator = JwtValidator::new(JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        rsa_public_key_der: pub_der,
        expected_audience: expected_audience.to_owned(),
        tenant_id: Some(2),
        max_token_lifetime_seconds: u64::MAX,
        ..Default::default()
    });
    validator.validate(&token)
}

/// RFC 7519 allows `aud` to be an array. A token listing the configured
/// audience alongside others must authenticate.
#[test]
fn array_audience_containing_the_expected_value_authenticates() {
    let identity = validate_rs256_payload_for_audience(
        r#"{"sub":"alice","aud":["other","nodedb"],"iat":1,"exp":9999999999,"user_id":5}"#,
        "nodedb",
    )
    .expect("an array audience listing the expected value must authenticate");

    assert_eq!(identity.username, "alice");
}

/// The match is exact equality against one element — an array audience
/// with no matching element is rejected, however its values are shaped.
#[test]
fn array_audience_without_the_expected_value_is_rejected() {
    assert_eq!(
        validate_rs256_payload_for_audience(
            r#"{"sub":"alice","aud":["other"],"iat":1,"exp":9999999999,"user_id":5}"#,
            "nodedb",
        )
        .err(),
        Some(JwtError::InvalidAudience)
    );
    // A value that merely contains the expected audience is not a match.
    assert_eq!(
        validate_rs256_payload_for_audience(
            r#"{"sub":"alice","aud":["nodedb-staging"],"iat":1,"exp":9999999999,"user_id":5}"#,
            "nodedb",
        )
        .err(),
        Some(JwtError::InvalidAudience)
    );
}

#[test]
fn string_audience_still_authenticates() {
    let identity = validate_rs256_payload_for_audience(
        r#"{"sub":"alice","aud":"nodedb","iat":1,"exp":9999999999,"user_id":5}"#,
        "nodedb",
    )
    .expect("a single-string audience must keep working");

    assert_eq!(identity.username, "alice");
}

#[test]
fn audience_claim_accepts_both_rfc_shapes() {
    let single: JwtClaims =
        sonic_rs::from_str(r#"{"sub":"alice","aud":"nodedb"}"#).expect("string aud parses");
    assert_eq!(single.aud, vec!["nodedb".to_owned()]);

    let multiple: JwtClaims =
        sonic_rs::from_str(r#"{"sub":"alice","aud":["a","b"]}"#).expect("array aud parses");
    assert_eq!(multiple.aud, vec!["a".to_owned(), "b".to_owned()]);

    let absent: JwtClaims = sonic_rs::from_str(r#"{"sub":"alice"}"#).expect("absent aud parses");
    assert!(absent.aud.is_empty());
}

#[test]
fn externally_asserted_superuser_flag_does_not_grant_superuser() {
    let identity = validate_rs256_payload(
        r#"{"sub":"alice","tenant_id":999,"roles":["readwrite"],"is_superuser":true,"iat":1,"exp":9999999999,"user_id":99}"#,
    );

    assert!(!identity.is_superuser());
    assert!(!identity.roles.contains(&Role::Superuser));
    assert!(identity.roles.contains(&Role::ReadWrite));
    assert!(!identity.can_access_database(nodedb_types::id::DatabaseId::new(9_999)));
}

#[test]
fn externally_asserted_superuser_role_does_not_grant_superuser() {
    let identity = validate_rs256_payload(
        r#"{"sub":"alice","tenant_id":999,"roles":["superuser","readonly"],"is_superuser":false,"iat":1,"exp":9999999999,"user_id":99}"#,
    );

    assert!(!identity.is_superuser());
    assert!(!identity.roles.contains(&Role::Superuser));
    assert!(identity.roles.contains(&Role::ReadOnly));
}

#[test]
fn rs256_roundtrip() {
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};

    // Generate a test RSA key pair.
    let mut rng = getrandom::SysRng;
    let private_key = rsa::PrivateKey::new(&mut rng, TEST_RSA_BITS).unwrap();
    let public_key = rsa::PublicKey::from(&private_key);

    // Export public key as DER (PKCS#8).
    let pub_der = {
        use rsa::pkcs8::EncodePublicKey;
        public_key.to_public_key_der().unwrap().as_ref().to_vec()
    };

    // Build JWT manually.
    let header = base64_url_encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let payload_json =
        r#"{"sub":"bob","tenant_id":999,"roles":["admin"],"iat":1,"exp":9999999999,"user_id":99}"#;
    let payload = base64_url_encode(payload_json.as_bytes());
    let signing_input = format!("{header}.{payload}");

    // Sign with RSA PKCS#1 v1.5.
    let signing_key = SigningKey::<sha2_011::Sha256>::new(private_key);
    let sig: rsa::pkcs1v15::Signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = base64_url_encode(&sig.to_bytes());

    let token = format!("{signing_input}.{sig_b64}");

    // Validate.
    let config = JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        rsa_public_key_der: pub_der,
        tenant_id: Some(2),
        max_token_lifetime_seconds: u64::MAX,
        ..Default::default()
    };
    let validator = JwtValidator::new(config);
    let identity = validator.validate(&token).unwrap();
    assert_eq!(identity.username, "bob");
    assert_eq!(identity.tenant_id, TenantId::new(2));
    assert_eq!(identity.user_id, 99);
}

#[test]
fn rs256_wrong_key_rejected() {
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};

    let mut rng = getrandom::SysRng;
    let key1 = rsa::PrivateKey::new(&mut rng, TEST_RSA_BITS).unwrap();
    let key2 = rsa::PrivateKey::new(&mut rng, TEST_RSA_BITS).unwrap();
    let pub2 = rsa::PublicKey::from(&key2);

    let pub2_der = {
        use rsa::pkcs8::EncodePublicKey;
        pub2.to_public_key_der().unwrap().as_ref().to_vec()
    };

    let header = base64_url_encode(br#"{"alg":"RS256","typ":"JWT"}"#);
    let payload = base64_url_encode(br#"{"sub":"x","exp":9999999999}"#);
    let signing_input = format!("{header}.{payload}");

    // Sign with key1.
    let signing_key = SigningKey::<sha2_011::Sha256>::new(key1);
    let sig: rsa::pkcs1v15::Signature = signing_key.sign(signing_input.as_bytes());
    let sig_b64 = base64_url_encode(&sig.to_bytes());
    let token = format!("{signing_input}.{sig_b64}");

    // Verify with key2 — should fail.
    let config = JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        rsa_public_key_der: pub2_der,
        tenant_id: Some(1),
        max_token_lifetime_seconds: u64::MAX,
        ..Default::default()
    };
    let validator = JwtValidator::new(config);
    assert_eq!(
        validator.validate(&token).err(),
        Some(JwtError::InvalidSignature)
    );
}

fn time_claims(iat: u64, exp: u64) -> JwtClaims {
    JwtClaims {
        sub: "alice".into(),
        tenant_id: 999,
        roles: Vec::new(),
        exp,
        nbf: 0,
        iat,
        iss: String::new(),
        aud: Vec::new(),
        user_id: 1,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: std::collections::HashMap::new(),
    }
}

#[test]
fn time_claims_require_exp_iat_and_bounded_lifetime() {
    assert_eq!(
        validate_time_claims(&time_claims(10, 0), 10, 0, 100),
        Err(JwtError::MissingExpiration)
    );
    assert_eq!(
        validate_time_claims(&time_claims(0, 20), 10, 0, 100),
        Err(JwtError::MissingIssuedAt)
    );
    assert_eq!(
        validate_time_claims(&time_claims(20, 10), 10, 0, 100),
        Err(JwtError::InvalidIssuedAt)
    );
    assert_eq!(
        validate_time_claims(&time_claims(10, 111), 10, 0, 100),
        Err(JwtError::TokenLifetimeExceeded)
    );
    assert_eq!(
        validate_time_claims(&time_claims(20, 30), 10, 0, 100),
        Err(JwtError::InvalidIssuedAt)
    );
    assert!(validate_time_claims(&time_claims(10, 30), 20, 0, 100).is_ok());
}

#[test]
fn unsupported_algorithm_rejected() {
    let header = base64_url_encode(br#"{"alg":"ES256"}"#);
    let payload = base64_url_encode(br#"{"sub":"x","exp":9999999999}"#);
    let sig = base64_url_encode(b"fakesig");
    let token = format!("{header}.{payload}.{sig}");

    let validator = JwtValidator::new(JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        tenant_id: Some(1),
        ..Default::default()
    });
    assert_eq!(
        validator.validate(&token).err(),
        Some(JwtError::UnsupportedAlgorithm)
    );
}

#[test]
fn configured_algorithm_cannot_be_overridden_by_header() {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    let secret = b"shared-secret";
    let header = base64_url_encode(br#"{"alg":"HS256"}"#);
    let payload = base64_url_encode(br#"{"sub":"x","iat":1,"exp":2}"#);
    let signing_input = format!("{header}.{payload}");
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("valid HMAC fixture key");
    mac.update(signing_input.as_bytes());
    let token = format!(
        "{signing_input}.{}",
        base64_url_encode(&mac.finalize().into_bytes())
    );
    let validator = JwtValidator::new(JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        hmac_secret: secret.to_vec(),
        rsa_public_key_der: vec![1],
        tenant_id: Some(1),
        ..Default::default()
    });
    assert_eq!(
        validator.validate(&token).err(),
        Some(JwtError::UnsupportedAlgorithm)
    );
}

#[test]
fn signed_hs256_token_without_expiration_is_rejected() {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    let secret = b"shared-secret";
    let issued_at = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("test clock must be after epoch")
        .as_secs();
    let header = base64_url_encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let payload = base64_url_encode(
        format!(
            r#"{{"sub":"alice","iss":"https://issuer.example/","aud":"nodedb-api","iat":{issued_at},"user_id":7}}"#
        )
        .as_bytes(),
    );
    let signing_input = format!("{header}.{payload}");
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("valid HMAC fixture key");
    mac.update(signing_input.as_bytes());
    let token = format!(
        "{signing_input}.{}",
        base64_url_encode(&mac.finalize().into_bytes())
    );
    let validator = JwtValidator::new(JwtConfig {
        algorithm: Some(JwtAlgorithm::Hs256),
        hmac_secret: secret.to_vec(),
        expected_issuer: "https://issuer.example/".into(),
        expected_audience: "nodedb-api".into(),
        tenant_id: Some(42),
        ..Default::default()
    });

    assert_eq!(
        validator.validate(&token).err(),
        Some(JwtError::MissingExpiration)
    );
}

#[test]
fn none_algorithm_rejected() {
    let header = base64_url_encode(br#"{"alg":"none"}"#);
    let payload = base64_url_encode(br#"{"sub":"x","iat":1,"exp":2}"#);
    let token = format!("{header}.{payload}.");
    let validator = JwtValidator::new(JwtConfig {
        algorithm: Some(JwtAlgorithm::Rs256),
        tenant_id: Some(1),
        ..Default::default()
    });
    assert_eq!(
        validator.validate(&token).err(),
        Some(JwtError::UnsupportedAlgorithm)
    );
}
