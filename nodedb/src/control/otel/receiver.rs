// SPDX-License-Identifier: BUSL-1.1

//! OTLP/HTTP receiver on dedicated port 4318.
//!
//! Endpoints:
//! - POST `/v1/metrics`  — OTLP metrics → timeseries engine
//! - POST `/v1/traces`   — OTLP traces → document engine (as structured spans)
//! - POST `/v1/logs`     — OTLP logs → document engine (with timestamp indexing)

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use prost::Message;
use tracing::info;

use super::auth_error::OtelAuthError;
use super::ilp::{log_to_ilp, metric_to_ilp, span_to_ilp};
use super::proto;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::tls_policy::TransportSecurity;
use crate::control::server::session_auth;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// Configuration for the OTLP receiver.
#[derive(Debug, Clone)]
pub struct OtelConfig {
    /// Whether to enable OTLP ingest endpoints.
    pub enabled: bool,
    /// Listen address for OTLP/HTTP (default: 0.0.0.0:4318).
    pub listen: SocketAddr,
}

impl Default for OtelConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            listen: SocketAddr::from(([0, 0, 0, 0], 4318)),
        }
    }
}

/// Start the OTLP/HTTP receiver on its dedicated port.
///
/// Spawns an independent axum server. Call from main after SharedState is created.
pub async fn run(config: OtelConfig, shared: Arc<SharedState>) -> std::io::Result<()> {
    if !config.enabled {
        return Ok(());
    }

    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    info!(addr = %config.listen, "OTLP/HTTP receiver started");
    axum::serve(
        listener,
        router(shared).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await
    .map_err(std::io::Error::other)
}

/// The OTLP/HTTP route table.
///
/// Split out of [`run`] so a caller can serve these handlers on a listener it
/// owns — the transport gate they run is only observable end to end, over a
/// real socket.
pub fn router(shared: Arc<SharedState>) -> Router {
    Router::new()
        .route("/v1/metrics", post(receive_metrics))
        .route("/v1/traces", post(receive_traces))
        .route("/v1/logs", post(receive_logs))
        .with_state(shared)
}

/// POST `/v1/metrics` — OTLP metrics receiver.
///
/// Accepts protobuf `ExportMetricsServiceRequest` (optionally gzip-compressed).
/// Maps OTLP metric types (gauge, sum, histogram) to ILP for timeseries ingest.
pub async fn receive_metrics(
    State(state): State<Arc<SharedState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let peer_addr = peer.to_string();
    let identity = match authenticate_otel(&headers, &state, &peer_addr).await {
        Ok(identity) => identity,
        Err(error) => return (StatusCode::UNAUTHORIZED, error.to_string()),
    };
    let req: proto::ExportMetricsServiceRequest = match decode_http_otlp(&headers, &body) {
        Ok(r) => r,
        Err(e) => return e,
    };

    let mut accepted = 0u64;
    let mut rejected = 0u64;

    for rm in &req.resource_metrics {
        let resource_tags = proto::resource_tags(&rm.resource);

        for sm in &rm.scope_metrics {
            for metric in &sm.metrics {
                let lines = metric_to_ilp(metric, &resource_tags);
                if lines.is_empty() {
                    continue;
                }
                let payload = lines.join("\n");

                // A stored count below the lines sent is the lines the
                // resolve rejected.
                match ingest_ilp(&state, &identity, &peer_addr, &payload).await {
                    Ok(n) => {
                        accepted += n;
                        rejected += (lines.len() as u64).saturating_sub(n);
                    }
                    Err(_) => rejected += lines.len() as u64,
                }
            }
        }
    }

    (
        StatusCode::OK,
        format!("{{\"accepted\":{accepted},\"rejected\":{rejected}}}"),
    )
}

/// POST `/v1/traces` — OTLP traces receiver.
///
/// Stores spans as timeseries rows with trace_id, span_id, timestamps,
/// attributes, and status. Enables distributed trace querying via SQL.
pub async fn receive_traces(
    State(state): State<Arc<SharedState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let peer_addr = peer.to_string();
    let identity = match authenticate_otel(&headers, &state, &peer_addr).await {
        Ok(identity) => identity,
        Err(error) => return (StatusCode::UNAUTHORIZED, error.to_string()),
    };
    let req: proto::ExportTraceServiceRequest = match decode_http_otlp(&headers, &body) {
        Ok(r) => r,
        Err(e) => return e,
    };

    match ingest_traces(&state, &identity, &peer_addr, &req).await {
        Ok(span_count) => (StatusCode::OK, format!("{{\"spans\":{span_count}}}")),
        Err(error) => (StatusCode::FORBIDDEN, error.to_string()),
    }
}

/// POST `/v1/logs` — OTLP logs receiver.
///
/// Stores log records as timeseries rows with severity, body, timestamp, and trace correlation.
pub async fn receive_logs(
    State(state): State<Arc<SharedState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let peer_addr = peer.to_string();
    let identity = match authenticate_otel(&headers, &state, &peer_addr).await {
        Ok(identity) => identity,
        Err(error) => return (StatusCode::UNAUTHORIZED, error.to_string()),
    };
    let req: proto::ExportLogsServiceRequest = match decode_http_otlp(&headers, &body) {
        Ok(r) => r,
        Err(e) => return e,
    };

    match ingest_logs(&state, &identity, &peer_addr, &req).await {
        Ok(log_count) => (StatusCode::OK, format!("{{\"logs\":{log_count}}}")),
        Err(error) => (StatusCode::FORBIDDEN, error.to_string()),
    }
}

// ── Core ingest functions (shared by HTTP + gRPC handlers) ───────────────

/// Ingest an OTLP metrics request into the timeseries engine.
pub async fn ingest_metrics(
    shared: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    req: &proto::ExportMetricsServiceRequest,
) -> crate::Result<u64> {
    let mut lines = Vec::new();
    for rm in &req.resource_metrics {
        let resource_tags = proto::resource_tags(&rm.resource);
        for sm in &rm.scope_metrics {
            for metric in &sm.metrics {
                lines.extend(metric_to_ilp(metric, &resource_tags));
            }
        }
    }
    ingest_ilp(shared, identity, peer_addr, &lines.join("\n")).await
}

/// Ingest an OTLP traces request into the timeseries engine.
pub async fn ingest_traces(
    shared: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    req: &proto::ExportTraceServiceRequest,
) -> crate::Result<u64> {
    let mut lines = Vec::new();
    for rs in &req.resource_spans {
        let resource_tags = proto::resource_tags(&rs.resource);
        for ss in &rs.scope_spans {
            for span in &ss.spans {
                lines.push(span_to_ilp(span, &resource_tags));
            }
        }
    }
    ingest_ilp(shared, identity, peer_addr, &lines.join("\n")).await
}

/// Ingest an OTLP logs request into the timeseries engine.
pub async fn ingest_logs(
    shared: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    req: &proto::ExportLogsServiceRequest,
) -> crate::Result<u64> {
    let mut lines = Vec::new();
    for rl in &req.resource_logs {
        let resource_tags = proto::resource_tags(&rl.resource);
        for sl in &rl.scope_logs {
            for record in &sl.log_records {
                lines.push(log_to_ilp(record, &resource_tags));
            }
        }
    }
    ingest_ilp(shared, identity, peer_addr, &lines.join("\n")).await
}

/// Neither OTLP receiver terminates TLS: [`run`] and the sibling gRPC
/// receiver both serve a bare `TcpListener`, so every request that reaches a
/// handler arrived in the clear. Stated once, here, rather than assumed at
/// each call site — if either receiver ever gains TLS termination, this
/// constant is what has to stop being a constant.
const OTLP_TRANSPORT: TransportSecurity = TransportSecurity::Cleartext;

/// Authenticate an OTLP request and check it against the TLS policy.
///
/// The transport check lives inside authentication rather than beside it so a
/// handler cannot get the bearer gate while silently skipping
/// `reject_cleartext`. That is the failure this fixes: both receivers bind
/// `0.0.0.0` by default and consulted no transport policy at all, so an
/// operator who demanded TLS still got plaintext ingest ports accepting
/// authenticated writes. Folding it in is also what surfaced the gRPC
/// receiver's three handlers — they were a compile error, not a second audit.
pub(super) async fn authenticate_otel(
    headers: &HeaderMap,
    shared: &SharedState,
    peer_addr: &str,
) -> Result<AuthenticatedIdentity, OtelAuthError> {
    let header = headers
        .get("authorization")
        .ok_or(OtelAuthError::MissingHeader)?;
    let value = header.to_str().map_err(|_| OtelAuthError::HeaderEncoding)?;
    let token = value
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or(OtelAuthError::MalformedHeader)?;

    // A JWT goes through the shared bearer gate, which audits every refusal and login.
    // An OTLP request carries no session, so the session id stays empty.
    if token.matches('.').count() == 2
        && let Some((identity, _claims)) =
            session_auth::authenticate_bearer_jwt(shared, token, peer_addr, "").await
    {
        return admit_transport(shared, identity, peer_addr);
    }
    let identity = session_auth::verify_api_key_identity(shared, token, peer_addr, "OTLP")
        .ok_or(OtelAuthError::InvalidToken)?;
    admit_transport(shared, identity, peer_addr)
}

/// Refuse an authenticated OTLP request whose transport the TLS policy will
/// not accept.
///
/// Runs after authentication because the policy's superuser carve-out for
/// cleartext needs the identity — the same ordering `handle_ilp_connection`
/// uses for its own transport check.
fn admit_transport(
    shared: &SharedState,
    identity: AuthenticatedIdentity,
    peer_addr: &str,
) -> Result<AuthenticatedIdentity, OtelAuthError> {
    session_auth::check_transport_security(shared, &identity, OTLP_TRANSPORT, peer_addr)
        .map_err(|e| OtelAuthError::Transport(Box::new(e)))?;
    Ok(identity)
}

async fn ingest_ilp(
    shared: &Arc<SharedState>,
    identity: &AuthenticatedIdentity,
    peer_addr: &str,
    payload: &str,
) -> Result<u64, crate::Error> {
    if payload.is_empty() {
        return Ok(0);
    }
    crate::control::server::ilp_listener::flush_authenticated_ilp_batch(
        shared,
        identity,
        DatabaseId::DEFAULT,
        peer_addr,
        payload,
    )
    .await
}

/// Maximum accepted OTLP/HTTP request or decompressed body size (16 MiB).
const MAX_BODY: usize = 16 * 1024 * 1024;

fn decode_http_otlp<M: Message + Default>(
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<M, (StatusCode, String)> {
    let data = decompress_body(headers, body)?;
    M::decode(&data[..]).map_err(|e| (StatusCode::BAD_REQUEST, format!("decode error: {e}")))
}

fn decompress_body(headers: &HeaderMap, body: &Bytes) -> Result<Vec<u8>, (StatusCode, String)> {
    let is_gzip = headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.to_ascii_lowercase().contains("gzip"));
    if !is_gzip {
        if body.len() > MAX_BODY {
            return Err((
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("request body exceeds {MAX_BODY} bytes"),
            ));
        }
        return Ok(body.to_vec());
    }

    use std::io::Read;
    let mut limited = flate2::read::GzDecoder::new(&body[..]).take((MAX_BODY + 1) as u64);
    let mut decompressed = Vec::new();
    limited
        .read_to_end(&mut decompressed)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("gzip decode error: {e}")))?;
    if decompressed.len() > MAX_BODY {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("decompressed body exceeds {MAX_BODY} bytes"),
        ));
    }
    Ok(decompressed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    fn gzip_bytes(raw: &[u8]) -> Bytes {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
        encoder.write_all(raw).unwrap();
        Bytes::from(encoder.finish().unwrap())
    }

    fn gzip_headers() -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert("content-encoding", "gzip".parse().unwrap());
        h
    }

    #[test]
    fn decompress_body_accepts_valid_gzip_up_to_limit() {
        let payload = b"hello otlp";
        let gz = gzip_bytes(payload);
        let out = decompress_body(&gzip_headers(), &gz).expect("valid gzip");
        assert_eq!(out, payload);

        let exact = vec![0u8; MAX_BODY];
        let gz_exact = gzip_bytes(&exact);
        let out_exact = decompress_body(&gzip_headers(), &gz_exact).expect("exact MAX_BODY");
        assert_eq!(out_exact.len(), MAX_BODY);
    }

    #[test]
    fn decompress_body_rejects_gzip_bomb_with_payload_too_large() {
        let oversized = vec![0u8; MAX_BODY + 1024];
        let bomb = gzip_bytes(&oversized);
        assert!(
            bomb.len() < MAX_BODY / 10,
            "test payload must compress small"
        );

        let (status, _) = decompress_body(&gzip_headers(), &bomb).expect_err("must reject bomb");
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn decompress_body_rejects_corrupt_gzip_without_raw_fallback() {
        let raw_proto = Bytes::from_static(b"not-valid-gzip-bytes");
        let (status, _) =
            decompress_body(&gzip_headers(), &raw_proto).expect_err("corrupt gzip must fail");
        assert_eq!(status, StatusCode::BAD_REQUEST);

        let (empty_status, _) =
            decompress_body(&gzip_headers(), &Bytes::new()).expect_err("empty gzip must fail");
        assert_eq!(empty_status, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn decompress_body_bounds_uncompressed_payloads() {
        let headers = HeaderMap::new();
        let ok = Bytes::from(vec![1u8; 16]);
        assert_eq!(decompress_body(&headers, &ok).unwrap(), ok.as_ref());

        let too_big = Bytes::from(vec![0u8; MAX_BODY + 1]);
        let (status, _) = decompress_body(&headers, &too_big).expect_err("oversized raw body");
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[test]
    fn decode_http_otlp_propagates_413_and_400() {
        let bomb = gzip_bytes(&vec![0u8; MAX_BODY + 1]);
        let (status, _) =
            decode_http_otlp::<proto::ExportMetricsServiceRequest>(&gzip_headers(), &bomb)
                .expect_err("gzip bomb");
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

        let raw_msg = proto::ExportMetricsServiceRequest::default().encode_to_vec();
        let (status, _) = decode_http_otlp::<proto::ExportMetricsServiceRequest>(
            &gzip_headers(),
            &Bytes::from(raw_msg),
        )
        .expect_err("raw bytes with gzip header must not fall back");
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}
