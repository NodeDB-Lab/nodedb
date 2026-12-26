// SPDX-License-Identifier: BUSL-1.1

//! HTTPS acceptor that captures the negotiated TLS version per connection.
//!
//! `axum-server` terminates TLS inside its acceptor and then serves the
//! connection through a `hyper` service, so by the time a route runs the
//! `rustls` session is gone. Its [`Accept`] hook hands back *both* the
//! accepted stream and the service that will serve it, which is the one place
//! the handshake facts can be read and attached: this acceptor reads the
//! negotiated version off the stream and wraps the connection's service so
//! every request on it carries a [`TransportSecurity`] extension.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;

use axum::Extension;
use axum::middleware::AddExtension;
use axum_server::accept::Accept;
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use tokio::net::TcpStream;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::server::TlsStream;
use tower::Layer;
use tracing::warn;

use crate::control::security::tls_policy::TransportSecurity;
use crate::control::server::tls_reload::TlsAcceptorWatch;

/// The ALPN list HTTPS offers: HTTP/2 first, then HTTP/1.1.
const HTTP_ALPN: [&[u8]; 2] = [b"h2", b"http/1.1"];

/// The shared server config with the HTTP ALPN list.
///
/// The watch channel config serves every listener and carries no ALPN list. A
/// client that offers its own ALPN name is refused by a server list without
/// that name, so only HTTPS gets the list.
pub(crate) fn with_http_alpn(config: &ServerConfig) -> Arc<ServerConfig> {
    let mut config = config.clone();
    config.alpn_protocols = HTTP_ALPN.iter().map(|proto| proto.to_vec()).collect();
    Arc::new(config)
}

/// An HTTPS config that follows the TLS hot-reload watch channel.
///
/// A task swaps each new certificate into the returned config. An empty watch
/// value keeps the current certificate, so HTTPS never serves plaintext.
pub(crate) fn rustls_config_from_watch(mut watch: TlsAcceptorWatch) -> crate::Result<RustlsConfig> {
    let initial = watch
        .borrow_and_update()
        .as_deref()
        .map(with_http_alpn)
        .ok_or_else(|| crate::Error::Config {
            detail: "HTTP TLS is enabled but no server certificate is loaded".into(),
        })?;
    let config = RustlsConfig::from_config(initial);
    let reloaded = config.clone();
    tokio::spawn(async move {
        while watch.changed().await.is_ok() {
            let next = watch.borrow_and_update().as_deref().map(with_http_alpn);
            match next {
                Some(next) => reloaded.reload_from_config(next),
                None => warn!("TLS watch is empty, HTTPS keeps the current certificate"),
            }
        }
    });
    Ok(config)
}

/// A rustls acceptor that stamps each connection's transport security onto
/// every request served over it.
#[derive(Clone)]
pub(crate) struct TransportCapturingAcceptor {
    inner: RustlsAcceptor,
}

impl TransportCapturingAcceptor {
    pub(crate) fn new(config: RustlsConfig) -> Self {
        Self {
            inner: RustlsAcceptor::new(config),
        }
    }
}

impl<S> Accept<TcpStream, S> for TransportCapturingAcceptor
where
    S: Send + 'static,
{
    type Stream = TlsStream<TcpStream>;
    type Service = AddExtension<S, TransportSecurity>;
    type Future = Pin<Box<dyn Future<Output = io::Result<(Self::Stream, Self::Service)>> + Send>>;

    fn accept(&self, stream: TcpStream, service: S) -> Self::Future {
        let handshake = self.inner.accept(stream, service);
        Box::pin(async move {
            let (stream, service) = handshake.await?;
            let transport = {
                let (_, session) = stream.get_ref();
                TransportSecurity::from_rustls(session)
            };
            Ok((stream, Extension(transport).layer(service)))
        })
    }
}

#[cfg(test)]
#[path = "tls_accept_tests.rs"]
mod tests;
