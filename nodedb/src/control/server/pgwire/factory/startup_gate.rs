// SPDX-License-Identifier: BUSL-1.1

//! Sink gate for pgwire SCRAM startup.
//!
//! `pgwire::api::auth::sasl::SASLAuthStartupHandler` sends `AuthenticationOk`,
//! `ParameterStatus*`, `BackendKeyData`, and `ReadyForQuery` inside `on_startup`
//! as soon as the client's SCRAM proof validates. NodeDB must validate the
//! `database` startup parameter, user identity, connection admission cap, and
//! session binding after the proof succeeds — without leaking database names to
//! unauthenticated probes — and must never emit `AuthenticationOk` or
//! `ReadyForQuery` on a `FATAL` refusal.
//!
//! [`StartupSinkGate`] forwards `SASLContinue` and `SASLFinal` immediately and
//! buffers everything starting at `AuthenticationOk`. On success it flushes the
//! held burst in order. On a `FATAL` refusal the gate is dropped with the held
//! burst, and the connection loop sends the refusal and closes.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::sink::{Sink, SinkExt};
use pgwire::api::{ClientInfo, PgWireConnectionState, SessionExtensions};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::ProtocolVersion;
use pgwire::messages::response::TransactionStatus;
use pgwire::messages::startup::{Authentication, SecretKey};
use tokio_rustls::rustls::pki_types::CertificateDer;

pub(super) struct StartupSinkGate<'a, C> {
    inner: &'a mut C,
    holding: bool,
    held: Vec<PgWireBackendMessage>,
}

impl<'a, C> StartupSinkGate<'a, C> {
    pub(super) fn new(inner: &'a mut C) -> Self {
        Self {
            inner,
            holding: false,
            held: Vec::new(),
        }
    }

    pub(super) fn inner(&self) -> &C {
        self.inner
    }

    /// Override the connection's `BackendKeyData` both on the client handle
    /// and inside the held post-SCRAM message burst so every connection gets a
    /// server-wide unique backend PID and matching cancel secret.
    pub(super) fn set_backend_key_data(&mut self, pid: i32, secret: i32)
    where
        C: ClientInfo,
    {
        self.inner
            .set_pid_and_secret_key(pid, SecretKey::I32(secret));
        for msg in &mut self.held {
            if let PgWireBackendMessage::BackendKeyData(key) = msg {
                *key = pgwire::messages::startup::BackendKeyData::new(pid, SecretKey::I32(secret));
            }
        }
    }

    /// Flush every buffered post-SCRAM message (`AuthenticationOk`,
    /// `ParameterStatus*`, `BackendKeyData`, `ReadyForQuery`) in original order.
    pub(super) async fn flush_held(&mut self) -> Result<(), C::Error>
    where
        C: Sink<PgWireBackendMessage> + Unpin,
    {
        self.holding = false;
        let held = std::mem::take(&mut self.held);
        for msg in held {
            self.inner.feed(msg).await?;
        }
        self.inner.flush().await
    }
}

impl<C: ClientInfo> ClientInfo for StartupSinkGate<'_, C> {
    fn socket_addr(&self) -> SocketAddr {
        self.inner.socket_addr()
    }

    fn is_secure(&self) -> bool {
        self.inner.is_secure()
    }

    fn protocol_version(&self) -> ProtocolVersion {
        self.inner.protocol_version()
    }

    fn set_protocol_version(&mut self, version: ProtocolVersion) {
        self.inner.set_protocol_version(version);
    }

    fn pid_and_secret_key(&self) -> (i32, SecretKey) {
        self.inner.pid_and_secret_key()
    }

    fn set_pid_and_secret_key(&mut self, pid: i32, secret_key: SecretKey) {
        self.inner.set_pid_and_secret_key(pid, secret_key);
    }

    fn state(&self) -> PgWireConnectionState {
        self.inner.state()
    }

    fn set_state(&mut self, new_state: PgWireConnectionState) {
        self.inner.set_state(new_state);
    }

    fn transaction_status(&self) -> TransactionStatus {
        self.inner.transaction_status()
    }

    fn set_transaction_status(&mut self, new_status: TransactionStatus) {
        self.inner.set_transaction_status(new_status);
    }

    fn metadata(&self) -> &HashMap<String, String> {
        self.inner.metadata()
    }

    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        self.inner.metadata_mut()
    }

    fn session_extensions(&self) -> &SessionExtensions {
        self.inner.session_extensions()
    }

    fn sni_server_name(&self) -> Option<&str> {
        self.inner.sni_server_name()
    }

    fn client_certificates<'a>(&self) -> Option<&[CertificateDer<'a>]> {
        self.inner.client_certificates()
    }
}

impl<C: Sink<PgWireBackendMessage> + Unpin> Sink<PgWireBackendMessage> for StartupSinkGate<'_, C> {
    type Error = C::Error;

    fn poll_ready(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.holding {
            Poll::Ready(Ok(()))
        } else {
            Pin::new(&mut *this.inner).poll_ready(cx)
        }
    }

    fn start_send(self: Pin<&mut Self>, item: PgWireBackendMessage) -> Result<(), Self::Error> {
        let this = self.get_mut();
        if this.holding
            || matches!(
                item,
                PgWireBackendMessage::Authentication(Authentication::Ok)
            )
        {
            this.holding = true;
            this.held.push(item);
            Ok(())
        } else {
            Pin::new(&mut *this.inner).start_send(item)
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.holding {
            Poll::Ready(Ok(()))
        } else {
            Pin::new(&mut *this.inner).poll_flush(cx)
        }
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let this = self.get_mut();
        if this.holding {
            Poll::Ready(Ok(()))
        } else {
            Pin::new(&mut *this.inner).poll_close(cx)
        }
    }
}
