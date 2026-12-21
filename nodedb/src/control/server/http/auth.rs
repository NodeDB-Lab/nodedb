// SPDX-License-Identifier: BUSL-1.1

//! HTTP API authentication via API key bearer tokens.
//!
//! Extracts `AuthenticatedIdentity` from the `Authorization: Bearer ndb_...` header.
//! Falls back to trust mode if configured.

use std::sync::Arc;

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use nodedb_types::error::sqlstate;

use crate::control::server::pgwire::types::error_map::numeric_code_to_sqlstate;

use crate::config::auth::AuthMode;
use crate::control::security::bearer::VerifiedBearer;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::session_auth;
use crate::control::state::SharedState;

/// Application state shared across all HTTP handlers.
#[derive(Clone)]
pub struct AppState {
    pub shared: Arc<SharedState>,
    pub auth_mode: AuthMode,
    /// Shared phased coordinator for graceful shutdown requests.
    pub shutdown_bus: crate::control::shutdown::ShutdownBus,
    /// DataFusion query context for SQL planning (Send + Sync).
    pub query_ctx: Arc<crate::control::planner::context::QueryContext>,
}

/// Try to validate a Bearer token as a JWT via the JWKS registry.
///
/// Returns `Some(identity)` if the token is a valid JWT with 2 dots, the
/// registry verifies the signature, and the token passes the state-dependent
/// `[auth.jwt]` policy (declared scopes, JIT-provisioned account status).
/// Returns `None` otherwise — a policy refusal falls through to the remaining
/// credential kinds and ends as a generic `invalid bearer token`, disclosing
/// nothing about why the token was refused.
///
/// The dot-count check gates entry into the shared two-stage validator
/// ([`authenticate_bearer_jwt`](session_auth::authenticate_bearer_jwt)) rather
/// than being folded into it: API keys (`ndb_...`) never have 2 dots, so this
/// keeps every non-JWT bearer token out of JWKS validation entirely instead of
/// paying for (and logging) a doomed verification attempt on each one.
///
/// Validation is awaited, never blocked on: a JWKS cache miss fetches the
/// provider's key set over the network, and the whole HTTP request path runs on
/// Tokio worker threads, so blocking here will stall a worker at best and
/// abort the request at worst.
///
/// The request's session id is minted before verification.
/// The login's `AuthSuccess` entry and the request's `$auth.session_id` carry the same id.
async fn try_validate_jwt(
    state: &AppState,
    token: &str,
    peer_addr: &str,
) -> Result<Option<(AuthenticatedIdentity, VerifiedBearer)>, ApiError> {
    if token.matches('.').count() != 2 {
        return Ok(None);
    }
    let session_id = crate::control::security::auth_context::generate_session_id()?;
    Ok(
        session_auth::authenticate_bearer_jwt(&state.shared, token, peer_addr, &session_id)
            .await
            .map(|(identity, claims)| (identity, VerifiedBearer { claims, session_id })),
    )
}

/// Enforce the TLS policy for a resolved HTTP identity.
///
/// HTTP has no connection-scoped session object to hang this off, so it runs
/// at the same place the identity appears: every route resolves its identity
/// through [`resolve_identity`] or [`resolve_auth_parts`], and neither returns
/// one that has not been through here. `transport` is the value the listener
/// captured at accept (see [`transport`](super::transport)).
fn enforce_transport_policy(
    state: &AppState,
    identity: &AuthenticatedIdentity,
    transport: crate::control::security::tls_policy::TransportSecurity,
    peer_addr: &str,
) -> Result<(), ApiError> {
    session_auth::check_transport_security(&state.shared, identity, transport, peer_addr)
        .map_err(ApiError::from)
}

/// Resolve an authenticated identity from HTTP headers, then enforce the TLS
/// policy against the connection it arrived on.
///
/// Authentication order:
/// 1. `Authorization: Bearer eyJ...` — JWT (if JwksRegistry configured)
/// 2. `Authorization: Bearer ndb_...` — API key
/// 3. Trust mode (no header required) — if configured
pub async fn resolve_identity(
    headers: &HeaderMap,
    state: &AppState,
    peer_addr: &str,
    transport: crate::control::security::tls_policy::TransportSecurity,
) -> Result<AuthenticatedIdentity, ApiError> {
    let (identity, _) = resolve_credentials_unchecked(headers, state, peer_addr).await?;
    enforce_transport_policy(state, &identity, transport, peer_addr)?;
    session_auth::check_lockdown(&state.shared, &identity, peer_addr)?;
    Ok(identity)
}

/// The credential half of [`resolve_identity`], without the transport check.
///
/// Each credential kind is tried once, so one refused JWT leaves one `AuthFailure` entry.
/// Returns the verified bearer token when the identity came from a JWT.
///
/// Private on purpose: an identity that has not been through
/// [`enforce_transport_policy`] must not leave this module.
async fn resolve_credentials_unchecked(
    headers: &HeaderMap,
    state: &AppState,
    peer_addr: &str,
) -> Result<(AuthenticatedIdentity, Option<VerifiedBearer>), ApiError> {
    if let Some(auth_header) = headers.get("authorization") {
        let auth_str = auth_header
            .to_str()
            .map_err(|_| ApiError::Unauthorized("invalid authorization header encoding".into()))?;

        if let Some(token) = auth_str.strip_prefix("Bearer ") {
            let token = token.trim();

            // Try JWT first (token has 2 dots = JWT format).
            if let Some((identity, bearer)) = try_validate_jwt(state, token, peer_addr).await? {
                return Ok((identity, Some(bearer)));
            }

            // Try API key.
            if let Some(identity) =
                session_auth::verify_api_key_identity(&state.shared, token, peer_addr, "HTTP")
            {
                return Ok((identity, None));
            }

            return Err(ApiError::Unauthorized("invalid bearer token".into()));
        }
    }

    if state.auth_mode == AuthMode::Trust {
        return session_auth::configured_trust_identity(&state.shared)
            .map(|identity| (identity, None))
            .ok_or_else(|| {
                ApiError::Unauthorized("configured trust identity is unavailable".into())
            });
    }

    Err(ApiError::Unauthorized(
        "missing Authorization: Bearer <token> header".into(),
    ))
}

/// Require tenant administration authority for an operation in `database_id`.
///
/// Tenant-admin actions are still bound to the identity's selected database;
/// a tenant administrator cannot use an HTTP endpoint to bypass its database
/// access scope.
pub fn require_tenant_admin_for_database(
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
) -> Result<(), ApiError> {
    use crate::control::security::identity::Role;

    if !identity.has_role(&Role::TenantAdmin) {
        return Err(ApiError::Forbidden(
            "WASM uploads require tenant_admin privileges".into(),
        ));
    }
    if !identity.can_access_database(database_id) {
        return Err(ApiError::Forbidden(format!(
            "permission denied for selected database {}",
            database_id.as_u64()
        )));
    }
    Ok(())
}

/// Resolve both authenticated identity and auth context from HTTP headers.
///
/// Uses `AuthContext::from_verified_jwt()` for JWTs so rich claims are retained
/// while authorization fields remain bound to the verified identity. Falls back
/// to `build_auth_context()` for API key / password auth.
pub async fn resolve_auth(
    headers: &HeaderMap,
    state: &AppState,
    peer_addr: &str,
    transport: crate::control::security::tls_policy::TransportSecurity,
) -> Result<
    (
        AuthenticatedIdentity,
        crate::control::security::auth_context::AuthContext,
    ),
    ApiError,
> {
    use crate::control::security::auth_context::AuthContext;

    let (identity, verified_jwt) = resolve_auth_parts(headers, state, peer_addr, transport).await?;
    let auth_ctx = match verified_jwt {
        Some(bearer) => {
            AuthContext::from_verified_jwt(&bearer.claims, &identity, bearer.session_id)
        }
        None => session_auth::build_auth_context(&identity)?,
    };
    let auth_ctx = apply_on_deny_header(headers, auth_ctx);
    Ok((identity, auth_ctx))
}

/// Resolve identity plus the raw ingredients a caller needs to build a
/// [`RequestAuthScope`](crate::control::security::request_scope::RequestAuthScope)
/// directly, instead of a pre-assembled `AuthContext`: the verified JWT
/// claims and the request's session id when authentication went through a JWT
/// bearer token (so `RequestAuthScope::builder().with_verified_jwt()` reproduces
/// the exact claim-derived enrichment `resolve_auth` gives
/// `AuthContext::from_verified_jwt`), or `None` for API key / trust / password auth.
pub(crate) async fn resolve_auth_parts(
    headers: &HeaderMap,
    state: &AppState,
    peer_addr: &str,
    transport: crate::control::security::tls_policy::TransportSecurity,
) -> Result<(AuthenticatedIdentity, Option<VerifiedBearer>), ApiError> {
    let (identity, bearer) = resolve_credentials_unchecked(headers, state, peer_addr).await?;
    enforce_transport_policy(state, &identity, transport, peer_addr)?;
    session_auth::check_lockdown(&state.shared, &identity, peer_addr)?;
    Ok((identity, bearer))
}

/// Parse the `X-On-Deny` header into a `DenyMode`, if present and valid.
///
/// HTTP accepts only the trimmed, case-insensitive tokens `SILENT` and `ERROR`.
/// `ERROR` always uses this server-owned generic RLS response; DDL's richer
/// `ON DENY ERROR` syntax must not let an HTTP client control response content.
pub(crate) fn on_deny_header_mode(
    headers: &HeaderMap,
) -> Option<crate::control::security::deny::DenyMode> {
    use crate::control::security::deny::{DenyCodes, DenyError, DenyMode};

    let value = headers
        .get("x-on-deny")
        .and_then(|value| value.to_str().ok())?;

    if value.trim().eq_ignore_ascii_case("SILENT") {
        Some(DenyMode::Silent)
    } else if value.trim().eq_ignore_ascii_case("ERROR") {
        Some(DenyMode::Error(DenyError {
            code: DenyCodes::RLS_READ_DENIED.to_string(),
            message: "Access denied by row-level security policy".to_string(),
            detail: None,
        }))
    } else {
        None
    }
}

/// Build a request-scoped
/// [`ClientRequestScope`](crate::control::security::request_scope::ClientRequestScope)
/// for an HTTP request already bound to `database_id`, from the identity and
/// verified JWT resolved earlier in the same handler via
/// [`resolve_auth_parts`].
///
/// Collapses the construction dance every HTTP query route needs identically:
/// session database, `X-On-Deny` header, the connection's real peer address,
/// and (when present) verified-JWT enrichment.
///
/// `peer_addr` must be the accepted socket's address, from
/// [`PeerAddr`](super::peer::PeerAddr) — the scope stamps `$auth.risk_score`
/// from it, and a scope built without one is treated as unassessed and refused
/// by the request-admission gate whenever risk scoring is enabled. The result
/// keeps that address bound to the scope so the gate cannot be handed a
/// different one.
pub(crate) fn build_request_scope<'a, 'p>(
    identity: &'a AuthenticatedIdentity,
    verified_jwt: Option<&'a VerifiedBearer>,
    headers: &HeaderMap,
    state: &'a AppState,
    database_id: crate::types::DatabaseId,
    peer_addr: &'p str,
) -> crate::Result<crate::control::security::request_scope::ClientRequestScope<'a, 'p>> {
    let builder = crate::control::security::request_scope::RequestAuthScope::builder(
        identity,
        state.shared.auth_stores(),
    )
    .with_session_database(Some(database_id))
    .with_on_deny(on_deny_header_mode(headers))
    .with_optional_verified_jwt(verified_jwt.map(|bearer| &bearer.claims));
    // A bearer request keeps the session id its `AuthSuccess` entry recorded.
    let builder = match verified_jwt {
        Some(bearer) => builder.with_session_id(bearer.session_id.clone()),
        None => builder,
    };
    builder.build_for_client(peer_addr)
}

/// Apply [`on_deny_header_mode`] to an already-built `AuthContext`.
fn apply_on_deny_header(
    headers: &HeaderMap,
    mut auth_ctx: crate::control::security::auth_context::AuthContext,
) -> crate::control::security::auth_context::AuthContext {
    if let Some(mode) = on_deny_header_mode(headers) {
        auth_ctx.on_deny_override = Some(mode);
    }
    auth_ctx
}

/// HTTP API error type.
#[derive(Debug)]
pub enum ApiError {
    Unauthorized(String),
    Forbidden(String),
    BadRequest(String),
    Internal(String),
    /// 429 Too Many Requests with Retry-After header.
    RateLimited {
        message: String,
        retry_after_secs: u64,
    },
    /// 503 Service Unavailable for a transient refusal of SQLSTATE `57P03`,
    /// such as a dispatch capacity refusal. Nothing ran, so the client
    /// retries after `Retry-After`.
    Overloaded {
        message: String,
        code: nodedb_types::error::ErrorCode,
    },
    /// Arbitrary HTTP status from gateway error mapping.
    HttpStatus(u16, String),
    /// A gateway-mapped status for an error that carries a DETAIL line, as
    /// pgwire and native send it.
    Detailed {
        status: u16,
        message: String,
        detail: String,
    },
    /// An error with its NodeDB numeric code preserved (e.g. a DDL refusal),
    /// so the client's typed reconstruction gets more than a bare message.
    Coded {
        status: StatusCode,
        message: String,
        code: nodedb_types::error::ErrorCode,
        /// The typed error that caused this one, such as the Data-Plane
        /// refusal behind a DDL phase failure. `None` when there is none.
        cause: Option<Box<nodedb_types::NodeDbError>>,
    },
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        use super::types::HttpError;

        let plain = |status: StatusCode, message: String| {
            (status, axum::Json(HttpError::new(message))).into_response()
        };

        match self {
            ApiError::RateLimited {
                message,
                retry_after_secs,
            } => {
                let body = HttpError::new(message);
                let resp = (StatusCode::TOO_MANY_REQUESTS, axum::Json(body)).into_response();
                with_retry_after(resp, retry_after_secs)
            }
            ApiError::Overloaded { message, code } => {
                let body = HttpError::with_code(message, code.to_string());
                let resp = (StatusCode::SERVICE_UNAVAILABLE, axum::Json(body)).into_response();
                overloaded(resp)
            }
            ApiError::Coded {
                status,
                message,
                code,
                cause,
            } => {
                let is_overload = numeric_code_to_sqlstate(code) == sqlstate::SERVER_OVERLOAD;
                let body = HttpError::with_code(message, code.to_string());
                let body = match cause {
                    Some(cause) => body.caused_by(&cause),
                    None => body,
                };
                let resp = (status, axum::Json(body)).into_response();
                if is_overload { overloaded(resp) } else { resp }
            }
            ApiError::Unauthorized(msg) => plain(StatusCode::UNAUTHORIZED, msg),
            ApiError::Forbidden(msg) => plain(StatusCode::FORBIDDEN, msg),
            ApiError::BadRequest(msg) => plain(StatusCode::BAD_REQUEST, msg),
            ApiError::Internal(msg) => plain(StatusCode::INTERNAL_SERVER_ERROR, msg),
            ApiError::HttpStatus(code, msg) => plain(
                StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                msg,
            ),
            ApiError::Detailed {
                status,
                message,
                detail,
            } => (
                StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                axum::Json(HttpError::new(message).with_detail(detail)),
            )
                .into_response(),
        }
    }
}

/// Seconds a client waits before it retries a `57P03` capacity refusal.
const OVERLOAD_RETRY_AFTER_SECS: u64 = 1;

/// Finish a `57P03` answer: add `Retry-After` and count it under `http`.
/// Every overload answer HTTP sends passes through here.
fn overloaded(resp: Response) -> Response {
    crate::control::metrics::overload_responses()
        .record(crate::control::metrics::OverloadProtocol::Http);
    with_retry_after(resp, OVERLOAD_RETRY_AFTER_SECS)
}

/// Set the `Retry-After` header of `resp` to `secs`.
fn with_retry_after(mut resp: Response, secs: u64) -> Response {
    resp.headers_mut().insert(
        axum::http::header::RETRY_AFTER,
        axum::http::HeaderValue::from(secs),
    );
    resp
}

/// Axum extractor that resolves and enforces HTTP auth before a handler runs.
///
/// Add this as the first parameter to any handler that performs tenant-scoped
/// or admin work. Handlers that remain public (health probes, etc.) must
/// NOT include this extractor.
///
/// Produces a 401/403 response and short-circuits the handler if auth fails.
pub struct ResolvedIdentity(pub crate::control::security::identity::AuthenticatedIdentity);

impl ResolvedIdentity {
    /// The resolved tenant ID (convenience accessor).
    pub fn tenant_id(&self) -> crate::types::TenantId {
        self.0.tenant_id
    }
}

impl FromRequestParts<AppState> for ResolvedIdentity {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let peer = super::peer::peer_addr_from_parts(parts)?;
        let transport = super::transport::transport_from_parts(parts)?;
        let identity = resolve_identity(&parts.headers, state, &peer, transport).await?;
        Ok(ResolvedIdentity(identity))
    }
}

/// Like `ResolvedIdentity` but also resolves an `AuthContext` for handlers
/// that need fine-grained RLS / permission checks.
pub struct ResolvedAuth(
    pub crate::control::security::identity::AuthenticatedIdentity,
    pub crate::control::security::auth_context::AuthContext,
);

impl ResolvedAuth {
    pub fn tenant_id(&self) -> crate::types::TenantId {
        self.0.tenant_id
    }
}

impl FromRequestParts<AppState> for ResolvedAuth {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let peer = super::peer::peer_addr_from_parts(parts)?;
        let transport = super::transport::transport_from_parts(parts)?;
        let (identity, auth_ctx) = resolve_auth(&parts.headers, state, &peer, transport).await?;
        Ok(ResolvedAuth(identity, auth_ctx))
    }
}

#[cfg(test)]
#[path = "auth_tests.rs"]
mod tests;
