// SPDX-License-Identifier: BUSL-1.1

//! Firebase Service Account JSON parsing, validation, and envelope sealing.

use nodedb_types::DatabaseId;
use rsa::PrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use serde::Deserialize;
use zeroize::Zeroizing;

use super::error::PushError;
use super::types::{EncryptedFcmProvider, FCM_PROVIDER_NAME};
use crate::control::security::source_credential::{CredentialKek, open_bytes, seal_bytes};

/// Hardcoded Google OAuth2 token endpoint. Any `token_uri` present in the
/// uploaded Service Account JSON is intentionally ignored to prevent SSRF.
pub const GOOGLE_OAUTH_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";

/// Parsed Firebase Service Account credentials.
///
/// Deliberately omits `Debug` printing of `private_key`.
pub struct ParsedServiceAccount {
    pub project_id: String,
    pub client_email: String,
    pub private_key_id: String,
    pub private_key_pem: Zeroizing<String>,
}

impl std::fmt::Debug for ParsedServiceAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParsedServiceAccount")
            .field("project_id", &self.project_id)
            .field("client_email", &self.client_email)
            .field("private_key_id", &self.private_key_id)
            .field("private_key_pem", &"<redacted>")
            .finish()
    }
}

#[derive(Deserialize)]
struct RawServiceAccount {
    #[serde(rename = "type")]
    account_type: Option<String>,
    project_id: Option<String>,
    client_email: Option<String>,
    private_key: Option<String>,
    private_key_id: Option<String>,
    // `token_uri` and other fields are ignored by design.
}

/// Parse and validate a Firebase Service Account JSON payload.
pub fn parse_service_account_json(raw_json: &[u8]) -> Result<ParsedServiceAccount, PushError> {
    const MAX_SERVICE_ACCOUNT_JSON_BYTES: usize = 64 * 1024;
    if raw_json.len() > MAX_SERVICE_ACCOUNT_JSON_BYTES {
        return Err(PushError::InvalidServiceAccount {
            detail: "service account JSON exceeds 64 KiB limit".to_string(),
        });
    }
    let raw: RawServiceAccount =
        sonic_rs::from_slice(raw_json).map_err(|_| PushError::InvalidServiceAccount {
            detail: "invalid service account JSON".to_string(),
        })?;
    if let Some(kind) = raw.account_type.as_deref()
        && kind != "service_account"
    {
        return Err(PushError::InvalidServiceAccount {
            detail: format!("unsupported account type `{kind}`, expected `service_account`"),
        });
    }
    let project_id = require_non_empty(raw.project_id, "project_id")?;
    super::fcm::validate_project_id(&project_id).map_err(|e| PushError::InvalidServiceAccount {
        detail: e.to_string(),
    })?;
    let client_email = require_non_empty(raw.client_email, "client_email")?;
    let private_key_id = require_non_empty(raw.private_key_id, "private_key_id")?;
    let private_key_pem = Zeroizing::new(require_non_empty(raw.private_key, "private_key")?);

    // Validate PKCS#8 RSA PEM parses cleanly before accepting or sealing it.
    let _ =
        PrivateKey::from_pkcs8_pem(&private_key_pem).map_err(|e| PushError::InvalidPrivateKey {
            detail: e.to_string(),
        })?;

    Ok(ParsedServiceAccount {
        project_id,
        client_email,
        private_key_id,
        private_key_pem,
    })
}

fn require_non_empty(field: Option<String>, name: &str) -> Result<String, PushError> {
    match field {
        Some(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(PushError::InvalidServiceAccount {
            detail: format!("missing or empty field `{name}`"),
        }),
    }
}

/// Length-prefixed AAD binding the sealed private key to its exact provider row.
pub fn fcm_aad(
    database_id: DatabaseId,
    tenant_id: u64,
    provider: &str,
    project_id: &str,
    client_email: &str,
    private_key_id: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        16 + 32 + provider.len() + project_id.len() + client_email.len() + private_key_id.len(),
    );
    out.extend_from_slice(&database_id.as_u64().to_be_bytes());
    out.extend_from_slice(&tenant_id.to_be_bytes());
    for part in [provider, project_id, client_email, private_key_id] {
        out.extend_from_slice(&(part.len() as u64).to_be_bytes());
        out.extend_from_slice(part.as_bytes());
    }
    out
}

/// Seal a parsed Firebase Service Account into an [`EncryptedFcmProvider`].
///
/// Fails closed with [`PushError::EncryptionKeyMissing`] when `kek` is `None`.
pub fn seal_fcm_provider(
    kek: Option<&CredentialKek>,
    database_id: DatabaseId,
    tenant_id: u64,
    parsed: &ParsedServiceAccount,
    updated_at_ms: i64,
) -> Result<EncryptedFcmProvider, PushError> {
    let kek = kek.ok_or(PushError::EncryptionKeyMissing)?;
    let aad = fcm_aad(
        database_id,
        tenant_id,
        FCM_PROVIDER_NAME,
        &parsed.project_id,
        &parsed.client_email,
        &parsed.private_key_id,
    );
    let sealed_private_key_pem = seal_bytes(kek, &aad, parsed.private_key_pem.as_bytes())?;
    Ok(EncryptedFcmProvider {
        database_id,
        tenant_id,
        provider: FCM_PROVIDER_NAME.to_string(),
        project_id: parsed.project_id.clone(),
        client_email: parsed.client_email.clone(),
        private_key_id: parsed.private_key_id.clone(),
        sealed_private_key_pem,
        updated_at_ms,
    })
}

/// Open the sealed PKCS#8 RSA private key PEM from an [`EncryptedFcmProvider`].
///
/// Fails closed with [`PushError::EncryptionKeyMissing`] when `kek` is `None`.
pub fn open_fcm_private_key(
    kek: Option<&CredentialKek>,
    provider: &EncryptedFcmProvider,
) -> Result<Zeroizing<String>, PushError> {
    let kek = kek.ok_or(PushError::EncryptionKeyMissing)?;
    let aad = fcm_aad(
        provider.database_id,
        provider.tenant_id,
        &provider.provider,
        &provider.project_id,
        &provider.client_email,
        &provider.private_key_id,
    );
    let bytes = open_bytes(kek, &aad, &provider.sealed_private_key_pem)?;
    let pem_str =
        std::str::from_utf8(bytes.as_slice()).map_err(|e| PushError::InvalidPrivateKey {
            detail: format!("decrypted private key is not UTF-8: {e}"),
        })?;
    Ok(Zeroizing::new(pem_str.to_owned()))
}

#[cfg(test)]
mod tests {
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
}
