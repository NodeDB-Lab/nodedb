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
