// SPDX-License-Identifier: Apache-2.0

//! Shared TLS client configuration for `native` and `remote` transports.

use std::sync::Arc;

use nodedb_types::error::{NodeDbError, NodeDbResult};

/// TLS configuration for client connections.
#[derive(Debug, Clone, Default)]
pub struct TlsConfig {
    /// Enable TLS.
    pub enabled: bool,
    /// Path to CA certificate file (PEM). If `None`, loads system root certificates.
    pub ca_cert_path: Option<std::path::PathBuf>,
    /// Server name override for SNI and certificate verification.
    /// If `None`, derived from the connect address or connection host.
    pub server_name: Option<String>,
    /// Accept invalid certificates (DANGEROUS — for testing only).
    pub danger_accept_invalid_certs: bool,
}

/// Build a `rustls::ClientConfig` for client TLS connections.
pub(crate) fn build_tls_client_config(
    tls: &TlsConfig,
) -> NodeDbResult<tokio_rustls::rustls::ClientConfig> {
    use tokio_rustls::rustls;

    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| NodeDbError::sync_connection_failed(format!("TLS config: {e}")))?;

    if tls.danger_accept_invalid_certs {
        let config = builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
            .with_no_client_auth();
        return Ok(config);
    }

    let root_store = if let Some(ca_path) = &tls.ca_cert_path {
        let mut store = rustls::RootCertStore::empty();
        let cert_file = std::fs::File::open(ca_path).map_err(|e| {
            NodeDbError::sync_connection_failed(format!("open CA cert {}: {e}", ca_path.display()))
        })?;
        let mut reader = std::io::BufReader::new(cert_file);
        for cert in rustls_pemfile::certs(&mut reader) {
            match cert {
                Ok(c) => {
                    store.add(c).map_err(|e| {
                        NodeDbError::sync_connection_failed(format!("add CA cert: {e}"))
                    })?;
                }
                Err(e) => {
                    return Err(NodeDbError::sync_connection_failed(format!(
                        "parse CA cert: {e}"
                    )));
                }
            }
        }
        if store.is_empty() {
            return Err(NodeDbError::sync_connection_failed(format!(
                "no CA certificates found in {}",
                ca_path.display()
            )));
        }
        store
    } else {
        load_system_root_store()?
    };

    Ok(builder
        .with_root_certificates(root_store)
        .with_no_client_auth())
}

fn load_system_root_store() -> NodeDbResult<tokio_rustls::rustls::RootCertStore> {
    let result = rustls_native_certs::load_native_certs();
    if result.certs.is_empty() {
        return Err(NodeDbError::sync_connection_failed(format!(
            "load system root certificates: zero roots found (errors: {:?})",
            result.errors
        )));
    }
    let mut store = tokio_rustls::rustls::RootCertStore::empty();
    let (added, ignored) = store.add_parsable_certificates(result.certs);
    if added == 0 {
        return Err(NodeDbError::sync_connection_failed(format!(
            "load system root certificates: no valid roots ({ignored} ignored, errors: {:?})",
            result.errors
        )));
    }
    if !result.errors.is_empty() || ignored > 0 {
        tracing::warn!(
            added,
            ignored,
            errors = ?result.errors,
            "loaded system root certificates with warnings"
        );
    }
    Ok(store)
}

/// Certificate verifier that accepts everything (DANGEROUS).
#[derive(Debug)]
struct NoCertVerifier;

impl tokio_rustls::rustls::client::danger::ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[tokio_rustls::rustls::pki_types::CertificateDer<'_>],
        _server_name: &tokio_rustls::rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: tokio_rustls::rustls::pki_types::UnixTime,
    ) -> Result<tokio_rustls::rustls::client::danger::ServerCertVerified, tokio_rustls::rustls::Error>
    {
        Ok(tokio_rustls::rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<tokio_rustls::rustls::SignatureScheme> {
        tokio_rustls::rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_tls_config_system_roots_succeeds() {
        let cfg = build_tls_client_config(&TlsConfig::default());
        assert!(cfg.is_ok(), "system root TLS config should build: {cfg:?}");
    }

    #[test]
    fn build_tls_config_danger_accept_invalid_certs_succeeds() {
        let cfg = build_tls_client_config(&TlsConfig {
            enabled: true,
            danger_accept_invalid_certs: true,
            ..Default::default()
        });
        assert!(cfg.is_ok());
    }

    #[test]
    fn build_tls_config_missing_ca_file_errors() {
        let err = build_tls_client_config(&TlsConfig {
            enabled: true,
            ca_cert_path: Some("/nonexistent/ca-cert-path.pem".into()),
            ..Default::default()
        })
        .expect_err("missing CA file must error");
        assert!(err.message().contains("open CA cert"));
    }

    #[test]
    fn build_tls_config_empty_ca_file_errors() {
        let empty = tempfile::NamedTempFile::new().expect("temp file");
        let err = build_tls_client_config(&TlsConfig {
            enabled: true,
            ca_cert_path: Some(empty.path().to_path_buf()),
            ..Default::default()
        })
        .expect_err("empty CA file must fail closed");
        assert!(err.message().contains("no CA certificates found"));
    }
}
