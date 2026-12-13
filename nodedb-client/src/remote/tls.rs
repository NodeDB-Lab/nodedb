// SPDX-License-Identifier: Apache-2.0

//! Rustls TLS connector and stream adapters for `tokio-postgres`.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use nodedb_types::error::NodeDbResult;
use sha2::{Digest, Sha256, Sha384, Sha512};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::ServerName;

use crate::tls::{TlsConfig, build_tls_client_config};

/// Error returned by pgwire rustls connection setup or handshake.
#[derive(Debug, thiserror::Error)]
pub enum RustlsTlsError {
    #[error("invalid TLS server name '{0}'")]
    InvalidServerName(String),
    #[error("TLS handshake failed: {0}")]
    Handshake(#[source] io::Error),
}

/// `tokio-postgres` [`MakeTlsConnect`] backed by `tokio-rustls`.
#[derive(Clone)]
pub struct RustlsMakeTlsConnect {
    config: Arc<rustls::ClientConfig>,
    server_name: Option<String>,
}

impl fmt::Debug for RustlsMakeTlsConnect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RustlsMakeTlsConnect")
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

impl RustlsMakeTlsConnect {
    /// Construct from [`TlsConfig`], loading custom or system root certificates.
    pub fn from_tls_config(tls: &TlsConfig) -> NodeDbResult<Self> {
        let config = build_tls_client_config(tls)?;
        Ok(Self {
            config: Arc::new(config),
            server_name: tls.server_name.clone(),
        })
    }
}

impl<S> MakeTlsConnect<S> for RustlsMakeTlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsTlsStream<S>;
    type TlsConnect = RustlsTlsConnect;
    type Error = RustlsTlsError;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        let effective = self.server_name.as_deref().unwrap_or(domain);
        let server_name = ServerName::try_from(effective.to_string())
            .map_err(|_| RustlsTlsError::InvalidServerName(effective.to_string()))?;
        Ok(RustlsTlsConnect {
            connector: tokio_rustls::TlsConnector::from(Arc::clone(&self.config)),
            server_name,
        })
    }
}

/// Per-connection TLS connector produced by [`RustlsMakeTlsConnect`].
pub struct RustlsTlsConnect {
    connector: tokio_rustls::TlsConnector,
    server_name: ServerName<'static>,
}

impl<S> TlsConnect<S> for RustlsTlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsTlsStream<S>;
    type Error = RustlsTlsError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let tls_stream = self
                .connector
                .connect(self.server_name, stream)
                .await
                .map_err(RustlsTlsError::Handshake)?;
            Ok(RustlsTlsStream(tls_stream))
        })
    }
}

/// TLS-wrapped pgwire stream implementing [`TlsStream`] with RFC 5929
/// `tls-server-end-point` channel binding.
pub struct RustlsTlsStream<S>(tokio_rustls::client::TlsStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for RustlsTlsStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for RustlsTlsStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> TlsStream for RustlsTlsStream<S> {
    fn channel_binding(&self) -> ChannelBinding {
        let (_, session) = self.0.get_ref();
        match session.peer_certificates().and_then(|certs| certs.first()) {
            Some(leaf_cert) => {
                ChannelBinding::tls_server_end_point(server_end_point_binding(leaf_cert.as_ref()))
            }
            None => ChannelBinding::none(),
        }
    }
}

pub(crate) fn server_end_point_binding(leaf_cert_der: &[u8]) -> Vec<u8> {
    use x509_parser::oid_registry::{
        OID_PKCS1_SHA384WITHRSA, OID_PKCS1_SHA512WITHRSA, OID_SIG_ECDSA_WITH_SHA384,
        OID_SIG_ECDSA_WITH_SHA512,
    };

    if let Ok((_, cert)) = x509_parser::parse_x509_certificate(leaf_cert_der) {
        let alg = &cert.signature_algorithm.algorithm;
        if *alg == OID_PKCS1_SHA384WITHRSA || *alg == OID_SIG_ECDSA_WITH_SHA384 {
            return Sha384::digest(leaf_cert_der).to_vec();
        }
        if *alg == OID_PKCS1_SHA512WITHRSA || *alg == OID_SIG_ECDSA_WITH_SHA512 {
            return Sha512::digest(leaf_cert_der).to_vec();
        }
    }
    Sha256::digest(leaf_cert_der).to_vec()
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use rcgen::{CertifiedKey, generate_simple_self_signed};
    use tokio_rustls::TlsAcceptor;
    use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

    use super::*;

    fn test_cert_and_acceptor(sans: Vec<String>) -> (CertifiedKey<rcgen::KeyPair>, TlsAcceptor) {
        let ck = generate_simple_self_signed(sans).expect("generate self-signed cert");
        let cert_der = ck.cert.der().clone();
        let key_der =
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der()));
        let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key_der)
        .expect("server config");
        (ck, TlsAcceptor::from(Arc::new(server_cfg)))
    }

    #[tokio::test]
    async fn sni_override_and_channel_binding() {
        let (ck, acceptor) = test_cert_and_acceptor(vec!["db.internal.test".to_string()]);
        let mut ca_file = tempfile::NamedTempFile::new().expect("temp file");
        ca_file
            .write_all(ck.cert.pem().as_bytes())
            .expect("write ca pem");

        let (server_io, client_io) = tokio::io::duplex(16 * 1024);
        let server_task = tokio::spawn(async move {
            let tls_stream = acceptor.accept(server_io).await.expect("server tls accept");
            let (_, session) = tls_stream.get_ref();
            session.server_name().map(str::to_string)
        });

        let tls_cfg = TlsConfig {
            enabled: true,
            ca_cert_path: Some(ca_file.path().to_path_buf()),
            server_name: Some("db.internal.test".to_string()),
            danger_accept_invalid_certs: false,
        };
        let mut maker = RustlsMakeTlsConnect::from_tls_config(&tls_cfg).expect("maker");
        // Connect domain differs from cert SAN; SNI override must supply "db.internal.test".
        let connector =
            MakeTlsConnect::<tokio::io::DuplexStream>::make_tls_connect(&mut maker, "127.0.0.1")
                .expect("make_tls_connect");
        let stream = connector
            .connect(client_io)
            .await
            .expect("client tls handshake");

        let observed_sni = server_task.await.expect("server task");
        assert_eq!(observed_sni.as_deref(), Some("db.internal.test"));

        // Exercise TlsStream::channel_binding and check RFC 5929 SHA-256 digest helper.
        let _binding = stream.channel_binding();
        let expected_hash = Sha256::digest(ck.cert.der().as_ref());
        assert_eq!(
            server_end_point_binding(ck.cert.der().as_ref()),
            &expected_hash[..]
        );
    }

    #[test]
    fn rfc5929_channel_binding_matches_signature_hash_algorithm() {
        let sha256_ck = generate_simple_self_signed(vec!["localhost".to_string()])
            .expect("generate sha256 cert");
        let binding_256 = server_end_point_binding(sha256_ck.cert.der().as_ref());
        assert_eq!(binding_256.len(), 32);
        assert_eq!(
            binding_256,
            &Sha256::digest(sha256_ck.cert.der().as_ref())[..]
        );

        let key_384 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384)
            .expect("generate P-384 key");
        let params_384 =
            rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("cert params");
        let cert_384 = params_384.self_signed(&key_384).expect("self-sign sha384");
        let binding_384 = server_end_point_binding(cert_384.der().as_ref());
        assert_eq!(binding_384.len(), 48);
        assert_eq!(binding_384, &Sha384::digest(cert_384.der().as_ref())[..]);
    }
}
