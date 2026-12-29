//! `NativeConnection` struct definition and construction (plain TCP / TLS).

use std::sync::atomic::AtomicU64;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::Limits;
use tokio::net::TcpStream;

use super::stream::ConnStream;
use crate::tls::{TlsConfig, build_tls_client_config};

/// A single connection to a NodeDB server using the native binary protocol.
pub struct NativeConnection {
    pub(super) stream: ConnStream,
    pub(super) seq: AtomicU64,
    pub(super) authenticated: bool,
    pub(super) tainted: bool,
    /// Protocol version negotiated during the handshake (0 = handshake not performed).
    pub proto_version: u16,
    /// Capability bits advertised by the server in `HelloAckFrame`.
    pub capabilities: u64,
    /// Human-readable server version string from `HelloAckFrame`.
    pub server_version: String,
    /// Per-operation limits from `HelloAckFrame`.
    pub limits: Limits,
}

impl NativeConnection {
    /// Connect to a NodeDB server at the given address (plain TCP).
    pub async fn connect(addr: &str) -> NodeDbResult<Self> {
        let stream = TcpStream::connect(addr)
            .await
            .map_err(|e| NodeDbError::sync_connection_failed(format!("connect to {addr}: {e}")))?;
        stream.set_nodelay(true).map_err(|e| {
            NodeDbError::sync_connection_failed(format!("set TCP_NODELAY on {addr}: {e}"))
        })?;
        let mut conn = Self {
            stream: ConnStream::Plain(stream),
            seq: AtomicU64::new(1),
            authenticated: false,
            tainted: false,
            proto_version: 0,
            capabilities: 0,
            server_version: String::new(),
            limits: Limits::default(),
        };
        conn.perform_client_handshake().await?;
        Ok(conn)
    }

    /// Connect to a NodeDB server with TLS using a pre-built `ClientConfig`.
    pub async fn connect_tls_with_config(
        addr: &str,
        tls_config: std::sync::Arc<tokio_rustls::rustls::ClientConfig>,
        server_name: Option<&str>,
    ) -> NodeDbResult<Self> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| NodeDbError::sync_connection_failed(format!("connect to {addr}: {e}")))?;
        tcp.set_nodelay(true).map_err(|e| {
            NodeDbError::sync_connection_failed(format!("set TCP_NODELAY on {addr}: {e}"))
        })?;

        let connector = tokio_rustls::TlsConnector::from(tls_config);
        let server_name = server_name.unwrap_or_else(|| extract_sni_host(addr));

        let sni = tokio_rustls::rustls::pki_types::ServerName::try_from(server_name.to_string())
            .map_err(|e| {
                NodeDbError::sync_connection_failed(format!(
                    "invalid server name '{server_name}': {e}"
                ))
            })?;

        let tls_stream = connector.connect(sni, tcp).await.map_err(|e| {
            NodeDbError::sync_connection_failed(format!("TLS handshake failed: {e}"))
        })?;

        let mut conn = Self {
            stream: ConnStream::Tls(Box::new(tls_stream)),
            seq: AtomicU64::new(1),
            authenticated: false,
            tainted: false,
            proto_version: 0,
            capabilities: 0,
            server_version: String::new(),
            limits: Limits::default(),
        };
        conn.perform_client_handshake().await?;
        Ok(conn)
    }

    /// Connect to a NodeDB server with TLS.
    pub async fn connect_tls(addr: &str, tls: &TlsConfig) -> NodeDbResult<Self> {
        let config = std::sync::Arc::new(build_tls_client_config(tls)?);
        Self::connect_tls_with_config(addr, config, tls.server_name.as_deref()).await
    }

    /// Whether this connection has been authenticated.
    pub fn is_authenticated(&self) -> bool {
        self.authenticated
    }

    /// Whether an in-flight RPC was cancelled or desynced on this stream.
    pub(crate) fn is_tainted(&self) -> bool {
        self.tainted
    }
}

fn extract_sni_host(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[')
        && let Some((host, _)) = rest.split_once(']')
    {
        return if host.is_empty() { "localhost" } else { host };
    }
    if addr.parse::<std::net::IpAddr>().is_ok() {
        return addr;
    }
    let host = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
    if host.is_empty() { "localhost" } else { host }
}

#[cfg(test)]
mod tests {
    use super::extract_sni_host;

    #[test]
    fn extract_sni_host_handles_ipv4_ipv6_and_hostnames() {
        assert_eq!(extract_sni_host("127.0.0.1:6433"), "127.0.0.1");
        assert_eq!(extract_sni_host("[::1]:6433"), "::1");
        assert_eq!(extract_sni_host("::1"), "::1");
        assert_eq!(extract_sni_host("db.internal:6433"), "db.internal");
        assert_eq!(extract_sni_host("localhost"), "localhost");
        assert_eq!(extract_sni_host(""), "localhost");
    }
}
