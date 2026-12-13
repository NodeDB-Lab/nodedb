// SPDX-License-Identifier: BUSL-1.1

//! External JWT role-boundary integration tests.

use base64::Engine;
use nodedb::config::auth::{JwtAuthConfig, JwtProviderConfig};
use nodedb::control::security::identity::Role;
use nodedb::control::security::jwks::registry::JwksRegistry;
use nodedb_test_support::jwks_fixture::loopback_egress;
use nodedb_types::id::DatabaseId;

async fn spawn_static_jwks(body: String) -> String {
    let listener = tokio::net::TcpListener::bind("[::]:0")
        .await
        .expect("JWKS fixture must bind");
    let addr = listener
        .local_addr()
        .expect("JWKS fixture must expose its address");
    tokio::spawn(async move {
        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        }
    });
    format!("http://localhost:{}/jwks.json", addr.port())
}

fn signed_jwt_fixture(roles: &[&str], is_superuser: bool) -> (String, String) {
    use rsa::pkcs1v15::SigningKey;
    use rsa::signature::{SignatureEncoding, Signer};
    use rsa::traits::PublicKeyParts;

    let mut rng = getrandom::SysRng;
    let private_key =
        rsa::PrivateKey::new(&mut rng, 1024).expect("RSA fixture key generation must succeed");
    let public_key = rsa::PublicKey::from(&private_key);
    let encode = |bytes: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    let jwks = format!(
        r#"{{"keys":[{{"kty":"RSA","kid":"external-role-boundary","alg":"RS256","use":"sig","n":"{}","e":"{}"}}]}}"#,
        encode(&public_key.n().as_ref().to_be_bytes_trimmed_vartime()),
        encode(&public_key.e().to_be_bytes_trimmed_vartime()),
    );
    let roles = roles
        .iter()
        .map(|role| format!(r#""{role}""#))
        .collect::<Vec<_>>()
        .join(",");
    let header = encode(br#"{"alg":"RS256","kid":"external-role-boundary"}"#);
    let issued_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("fixture clock must be after epoch")
        .as_secs();
    let expires_at = issued_at + 3_600;
    let payload = encode(
        format!(
            r#"{{"iss":"https://static-idp.example/","aud":"nodedb-api","sub":"alice","tenant_id":999,"roles":[{roles}],"is_superuser":{is_superuser},"iat":{issued_at},"exp":{expires_at},"user_id":42}}"#
        )
        .as_bytes(),
    );
    let signing_input = format!("{header}.{payload}");
    let signing_key = SigningKey::<sha2_011::Sha256>::new(private_key);
    let signature: rsa::pkcs1v15::Signature = signing_key.sign(signing_input.as_bytes());

    (
        jwks,
        format!("{signing_input}.{}", encode(&signature.to_bytes())),
    )
}

async fn registry_for(jwks: String) -> JwksRegistry {
    let jwks_url = spawn_static_jwks(jwks).await;
    JwksRegistry::init(
        JwtAuthConfig {
            providers: vec![JwtProviderConfig {
                name: "static-idp".into(),
                jwks_url,
                issuer: "https://static-idp.example/".into(),
                audience: "nodedb-api".into(),
                tenant_id: 42,
                revocation_url: None,
                revocation_poll_secs: 30,
                revocation_fail_closed: false,
            }],
            ..JwtAuthConfig::default()
        },
        loopback_egress(),
    )
    .await
    .expect("static provider configuration must initialize")
}

#[tokio::test]
async fn static_provider_ignores_externally_asserted_superuser_flag() {
    let (jwks, token) = signed_jwt_fixture(&["readwrite"], true);
    let identity = registry_for(jwks)
        .await
        .validate(&token)
        .await
        .expect("signed JWT must validate");

    assert_eq!(identity.tenant_id.as_u64(), 42);
    assert!(!identity.is_superuser);
    assert!(!identity.roles.contains(&Role::Superuser));
    assert!(identity.roles.contains(&Role::ReadWrite));
    assert!(!identity.can_access_database(DatabaseId::new(9_999)));
}

#[tokio::test]
async fn static_provider_filters_externally_asserted_superuser_role() {
    let (jwks, token) = signed_jwt_fixture(&["superuser", "readonly"], false);
    let identity = registry_for(jwks)
        .await
        .validate(&token)
        .await
        .expect("signed JWT must validate");

    assert_eq!(identity.tenant_id.as_u64(), 42);
    assert!(!identity.is_superuser);
    assert!(!identity.roles.contains(&Role::Superuser));
    assert!(identity.roles.contains(&Role::ReadOnly));
}
