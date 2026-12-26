// SPDX-License-Identifier: BUSL-1.1

use std::time::Duration;

use tokio::sync::watch;

use super::*;

fn self_signed_config() -> ServerConfig {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("self-signed");
    let cert_der = tokio_rustls::rustls::pki_types::CertificateDer::from(cert.cert.der().to_vec());
    let key_der =
        tokio_rustls::rustls::pki_types::PrivateKeyDer::try_from(cert.signing_key.serialize_der())
            .expect("private key der");
    ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config")
}

fn http_alpn() -> Vec<Vec<u8>> {
    vec![b"h2".to_vec(), b"http/1.1".to_vec()]
}

#[tokio::test]
async fn https_config_offers_http_alpn_and_follows_the_watch() {
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    let shared = Arc::new(self_signed_config());
    assert!(shared.alpn_protocols.is_empty());
    let (tx, rx) = watch::channel(Some(Arc::clone(&shared)));

    let config = rustls_config_from_watch(rx).expect("HTTPS config from watch");
    let initial = config.get_inner();
    assert_eq!(initial.alpn_protocols, http_alpn());
    assert!(
        shared.alpn_protocols.is_empty(),
        "the shared config other listeners read must keep no ALPN list"
    );

    tx.send(Some(Arc::new(self_signed_config())))
        .expect("send rotated config");
    let rotated = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let current = config.get_inner();
            if !Arc::ptr_eq(&current, &initial) {
                break current;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("HTTPS config follows a rotated certificate");
    assert_eq!(rotated.alpn_protocols, http_alpn());

    tx.send(None).expect("send empty value");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        Arc::ptr_eq(&config.get_inner(), &rotated),
        "an empty watch value keeps the current certificate"
    );
}

#[test]
fn empty_watch_refuses_https() {
    let (_tx, rx) = watch::channel(None);
    assert!(rustls_config_from_watch(rx).is_err());
}
