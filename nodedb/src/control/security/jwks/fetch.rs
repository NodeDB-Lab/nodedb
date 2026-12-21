// SPDX-License-Identifier: BUSL-1.1

//! JWKS HTTP fetcher: downloads and parses JWKS from provider endpoints.
//!
//! Handles HTTP fetch, JSON deserialization, key extraction, and error
//! reporting. Used by the registry for initial load and periodic refresh.
//!
//! SSRF defense: the request goes through the egress client. The URL and
//! every redirect hop pass the [`EgressPolicy`], and every address a host
//! resolves to is checked at connect time, so a rebinding DNS answer never
//! reaches a private address. A maximum of 3 redirect hops is allowed.

use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, info, warn};

use super::cache::JwksCache;
use super::key::{JwksResponse, VerificationKey, parse_jwk};
use crate::control::security::egress::{
    EgressClientOptions, EgressError, EgressFault, EgressPolicy, SystemLookup, classify,
    egress_client,
};

const MAX_REDIRECTS: usize = 3;

/// Cap on a JWKS response body. 1 MiB is far beyond any real JWKS document.
const MAX_BODY: usize = 1 << 20;

/// Cap on one JWKS request, connect and read included.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Fetch JWKS from a provider's endpoint and update the cache.
///
/// `cache_identity` is an internal generated cache key; `provider_name` is
/// retained for operator-facing log fields.
///
/// Returns the number of keys successfully parsed.
/// On HTTP or parse failure, logs a warning and returns 0 (cache unchanged).
pub async fn fetch_and_cache(
    cache_identity: &str,
    provider_name: &str,
    jwks_url: &str,
    cache: &JwksCache,
    policy: &EgressPolicy,
) -> usize {
    match fetch_jwks(jwks_url, policy).await {
        Ok(keys) => {
            let count = keys.len();
            if count > 0 {
                info!(
                    provider = %provider_name,
                    url = %jwks_url,
                    keys = count,
                    "JWKS fetched successfully"
                );
                cache.update_provider(cache_identity, keys);
            } else {
                warn!(
                    provider = %provider_name,
                    url = %jwks_url,
                    "JWKS response contained no usable signature keys"
                );
            }
            count
        }
        Err(e) => {
            // Log only the variant (no embedded body bytes) — error bodies
            // could carry cloud-metadata contents if SSRF guards ever fail
            // open. We never want that material in the log pipeline.
            warn!(
                provider = %provider_name,
                url = %jwks_url,
                error = e.category(),
                "JWKS fetch failed — using cached keys if available"
            );
            0
        }
    }
}

/// Fetch and parse JWKS from a URL, with full SSRF defense.
async fn fetch_jwks(
    url: &str,
    policy: &EgressPolicy,
) -> Result<Vec<VerificationKey>, JwksFetchError> {
    debug!(url = %url, "fetching JWKS");

    // Scheme and host before any connection, respecting the policy.
    policy
        .check_url(url)
        .map_err(JwksFetchError::UrlValidation)?;

    let client = egress_client(
        Arc::new(policy.clone()),
        Arc::new(SystemLookup),
        EgressClientOptions {
            timeout: Some(FETCH_TIMEOUT),
            connect_timeout: FETCH_TIMEOUT,
            read_timeout: FETCH_TIMEOUT,
            max_redirects: MAX_REDIRECTS,
        },
    )
    .map_err(|_| JwksFetchError::HttpClient)?;

    let response = client
        .get(url)
        .header("accept", "application/json")
        .send()
        .await
        .map_err(|e| match classify(&e) {
            EgressFault::TooManyRedirects(_) => JwksFetchError::RedirectLimit,
            EgressFault::Refused(refused) => JwksFetchError::UrlValidation(refused),
            EgressFault::Other => JwksFetchError::HttpRequest,
        })?;

    let status = response.status();
    if !status.is_success() {
        return Err(JwksFetchError::HttpStatus(status.as_u16()));
    }
    let body = read_bounded(response).await?;

    let jwks: JwksResponse =
        crate::util::bounded_json::from_slice(&body).map_err(|_| JwksFetchError::JsonParse)?;

    let keys: Vec<VerificationKey> = jwks.keys.iter().filter_map(parse_jwk).collect();

    Ok(keys)
}

/// The response body, read chunk by chunk. A hostile endpoint that sends
/// more than [`MAX_BODY`] bytes fails before the buffer grows past the cap.
async fn read_bounded(mut response: reqwest::Response) -> Result<Vec<u8>, JwksFetchError> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_BODY as u64)
    {
        return Err(JwksFetchError::BodyTooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| JwksFetchError::HttpBody)?
    {
        if body.len() + chunk.len() > MAX_BODY {
            return Err(JwksFetchError::BodyTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// JWKS fetch errors. Variants carry no external data so they cannot
/// smuggle response bodies into log sinks.
#[derive(Debug, thiserror::Error)]
pub enum JwksFetchError {
    #[error("JWKS URL failed validation: {0}")]
    UrlValidation(#[from] EgressError),
    #[error("HTTP client construction failed")]
    HttpClient,
    #[error("HTTP request failed")]
    HttpRequest,
    #[error("JWKS endpoint returned HTTP {0}")]
    HttpStatus(u16),
    #[error("failed to read response body")]
    HttpBody,
    #[error("JWKS response body exceeded size cap")]
    BodyTooLarge,
    #[error("JWKS JSON parse failed")]
    JsonParse,
    #[error("JWKS fetch exceeded redirect limit")]
    RedirectLimit,
}

impl JwksFetchError {
    /// Stable, body-free category string for log events.
    pub fn category(&self) -> &'static str {
        match self {
            Self::UrlValidation(_) => "url_validation",
            Self::HttpClient => "http_client",
            Self::HttpRequest => "http_request",
            Self::HttpStatus(_) => "http_status",
            Self::HttpBody => "http_body",
            Self::BodyTooLarge => "body_too_large",
            Self::JsonParse => "json_parse",
            Self::RedirectLimit => "redirect_limit",
        }
    }
}

/// The periodic JWKS refresh: refresh every target at the interval until shutdown.
///
/// Each tick reads `targets` afresh, so a catalog provider registered after
/// the start is refreshed too. Shutdown ends the loop mid-fetch.
/// Runs on the Control Plane.
pub(super) async fn run_refresh_loop(
    targets: Arc<parking_lot::RwLock<super::registry::targets::RefreshTargets>>,
    cache: Arc<JwksCache>,
    refresh_interval_secs: u64,
    policy: Arc<EgressPolicy>,
    mut shutdown: crate::control::shutdown::ShutdownReceiver,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(refresh_interval_secs));
    // The first tick fires at once. Startup already fetched.
    interval.tick().await;

    loop {
        tokio::select! {
            _ = shutdown.wait_cancelled() => return,
            _ = interval.tick() => {}
        }
        let snapshot = targets.read().snapshot();
        let refresh = async {
            for target in &snapshot {
                fetch_and_cache(
                    &target.cache_identity,
                    &target.provider_name,
                    &target.jwks_url,
                    &cache,
                    &policy,
                )
                .await;
            }
        };
        tokio::select! {
            _ = shutdown.wait_cancelled() => return,
            () = refresh => {}
        }
    }
}

#[cfg(test)]
#[path = "fetch_tests.rs"]
mod tests;
