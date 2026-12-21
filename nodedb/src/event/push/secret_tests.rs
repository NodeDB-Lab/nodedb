use super::*;
use rsa::pkcs8::{EncodePrivateKey, LineEnding};

fn test_rsa_pem() -> String {
    let mut rng = getrandom::SysRng;
    let key = PrivateKey::new(&mut rng, 1024).expect("rsa keygen");
    key.to_pkcs8_pem(LineEnding::LF)
        .expect("encode pkcs8")
        .to_string()
}

fn sa_json(pem: &str, token_uri: Option<&str>) -> Vec<u8> {
    let mut obj = sonic_rs::json!({
        "type": "service_account",
        "project_id": "demo-project",
        "private_key_id": "key-123",
        "private_key": pem,
        "client_email": "fcm@demo-project.iam.gserviceaccount.com"
    });
    if let Some(uri) = token_uri {
        obj["token_uri"] = sonic_rs::json!(uri);
    }
    sonic_rs::to_vec(&obj).expect("serialize sa json")
}

#[test]
fn valid_sa_round_trips_and_ignores_token_uri() {
    let pem = test_rsa_pem();
    let raw = sa_json(&pem, Some("https://evil.example/token"));
    let parsed = parse_service_account_json(&raw).expect("parses");
    assert_eq!(parsed.project_id, "demo-project");
    assert_eq!(parsed.private_key_id, "key-123");
    assert_eq!(
        GOOGLE_OAUTH_TOKEN_URI,
        "https://oauth2.googleapis.com/token"
    );

    let kek = CredentialKek::from_bytes([9; 32]);
    let encrypted =
        seal_fcm_provider(Some(&kek), DatabaseId::new(1), 7, &parsed, 1234).expect("seals");
    let opened = open_fcm_private_key(Some(&kek), &encrypted).expect("opens");
    assert_eq!(opened.as_str(), pem.as_str());
}

#[test]
fn wrong_database_or_tenant_aad_refused() {
    let pem = test_rsa_pem();
    let parsed = parse_service_account_json(&sa_json(&pem, None)).expect("parses");
    let kek = CredentialKek::from_bytes([9; 32]);
    let mut encrypted =
        seal_fcm_provider(Some(&kek), DatabaseId::new(1), 7, &parsed, 1234).expect("seals");
    encrypted.tenant_id = 8;
    assert!(matches!(
        open_fcm_private_key(Some(&kek), &encrypted),
        Err(PushError::Seal(_))
    ));
    encrypted.tenant_id = 7;
    encrypted.database_id = DatabaseId::new(2);
    assert!(matches!(
        open_fcm_private_key(Some(&kek), &encrypted),
        Err(PushError::Seal(_))
    ));
}

#[test]
fn missing_kek_and_invalid_pem_refused() {
    let pem = test_rsa_pem();
    let parsed = parse_service_account_json(&sa_json(&pem, None)).expect("parses");
    assert_eq!(
        seal_fcm_provider(None, DatabaseId::new(1), 7, &parsed, 1234).unwrap_err(),
        PushError::EncryptionKeyMissing
    );
    let bad = sa_json("not-a-valid-pem", None);
    assert!(matches!(
        parse_service_account_json(&bad),
        Err(PushError::InvalidPrivateKey { .. })
    ));
}

#[test]
fn invalid_project_id_refused_at_parse_time() {
    let pem = test_rsa_pem();
    for bad_id in ["../evil", "bad/id", "..", "."] {
        let obj = sonic_rs::json!({
            "type": "service_account",
            "project_id": bad_id,
            "private_key_id": "key-123",
            "private_key": pem,
            "client_email": "fcm@demo-project.iam.gserviceaccount.com"
        });
        let raw = sonic_rs::to_vec(&obj).expect("serialize sa json");
        assert!(
            matches!(
                parse_service_account_json(&raw),
                Err(PushError::InvalidServiceAccount { .. })
            ),
            "expected InvalidServiceAccount for project_id={bad_id}"
        );
    }
}
