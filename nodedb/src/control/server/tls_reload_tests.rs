use super::*;

#[test]
fn load_nonexistent_cert_fails() {
    let tls = TlsSettings {
        cert_path: "/nonexistent/cert.pem".into(),
        key_path: "/nonexistent/key.pem".into(),
        cert_reload_interval_secs: None,
        native: true,
        pgwire: true,
        http: true,
        resp: true,
        ilp: true,
    };
    assert!(load_server_config(&tls).is_err());
}

#[test]
fn acceptor_from_watch_reflects_updates_on_channel() {
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (tx, rx) = watch::channel(None);
    assert!(acceptor_from_watch(&rx).is_none());

    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).expect("self-signed");
    let cert_der = tokio_rustls::rustls::pki_types::CertificateDer::from(cert.cert.der().to_vec());
    let key_der =
        tokio_rustls::rustls::pki_types::PrivateKeyDer::try_from(cert.signing_key.serialize_der())
            .expect("private key der");
    let cfg = tokio_rustls::rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config");
    tx.send(Some(Arc::new(cfg))).expect("send config");
    assert!(acceptor_from_watch(&rx).is_some());
}
