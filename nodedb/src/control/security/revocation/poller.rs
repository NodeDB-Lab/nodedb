// SPDX-License-Identifier: BUSL-1.1

//! Background revocation feed poller using `nodedb`'s [`EgressPolicy`] HTTP client.

use std::sync::Arc;
use std::time::Duration;

use reqwest::Url;
use tracing::warn;

use crate::control::security::egress::{
    EgressClientOptions, EgressError, EgressFault, EgressPolicy, SystemLookup, classify,
    egress_client, url_host_for_log,
};
use crate::control::security::sessions::SessionRegistry;
use crate::control::shutdown::{LoopRegistry, ShutdownPhase, ShutdownReceiver, ShutdownWatch};

use super::index::{RevocationIndexHandle, utc_now};
use super::wire::Feed;

const MAX_REDIRECTS: usize = 3;
const MAX_BODY: usize = 4 << 20;
const MAX_PAGES_PER_POLL: usize = 64;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Summary of one completed [`RevocationPoller::poll_once`] cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PollSummary {
    pub pages: usize,
    pub entries: usize,
}

/// Errors emitted while fetching or decoding `GET /v1/revocations`.
#[derive(Debug, thiserror::Error)]
pub enum RevocationFetchError {
    #[error("revocation URL failed validation: {0}")]
    UrlValidation(#[from] EgressError),
    #[error("revocation HTTP client construction failed")]
    HttpClient,
    #[error("revocation HTTP request failed")]
    HttpRequest,
    #[error("revocation endpoint returned HTTP {0}")]
    HttpStatus(u16),
    #[error("failed to read revocation response body")]
    HttpBody,
    #[error("revocation response body exceeded size cap")]
    BodyTooLarge,
    #[error("revocation JSON parse failed")]
    JsonParse,
    #[error("revocation fetch exceeded redirect limit")]
    RedirectLimit,
}

impl RevocationFetchError {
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

/// Stateful poller for one provider's revocation feed.
pub struct RevocationPoller {
    provider_name: String,
    url: String,
    poll_secs: u64,
    cursor: Option<String>,
    index: RevocationIndexHandle,
    policy: Arc<EgressPolicy>,
    client: reqwest::Client,
}

impl RevocationPoller {
    pub fn new(
        provider_name: String,
        url: String,
        poll_secs: u64,
        index: RevocationIndexHandle,
        policy: Arc<EgressPolicy>,
    ) -> Result<Self, RevocationFetchError> {
        policy.check_url(&url)?;
        let client = egress_client(
            Arc::clone(&policy),
            Arc::new(SystemLookup),
            EgressClientOptions {
                timeout: Some(FETCH_TIMEOUT),
                connect_timeout: FETCH_TIMEOUT,
                read_timeout: FETCH_TIMEOUT,
                max_redirects: MAX_REDIRECTS,
            },
        )
        .map_err(|_| RevocationFetchError::HttpClient)?;
        Ok(Self {
            provider_name,
            url,
            poll_secs,
            cursor: None,
            index,
            policy,
            client,
        })
    }

    pub fn index(&self) -> &RevocationIndexHandle {
        &self.index
    }

    pub fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    /// Drain all available `?since=<next_cursor>` pages until `next_cursor` is
    /// `None`, preserving cached entries on error, then terminate any matching
    /// live OIDC sessions.
    pub async fn poll_once(
        &mut self,
        session_registry: Option<&SessionRegistry>,
    ) -> Result<PollSummary, RevocationFetchError> {
        let mut summary = PollSummary {
            pages: 0,
            entries: 0,
        };
        let mut absorbed_any = false;

        loop {
            if summary.pages >= MAX_PAGES_PER_POLL {
                warn!(
                    provider = %self.provider_name,
                    host = %url_host_for_log(&self.url),
                    pages = summary.pages,
                    "revocation feed exceeded max pages per poll; stopping pagination"
                );
                break;
            }
            let feed = match self.fetch_page(self.cursor.as_deref()).await {
                Ok(feed) => feed,
                Err(err) => {
                    self.index.record_failed_poll();
                    if absorbed_any {
                        self.kill_matching_sessions(session_registry);
                    }
                    return Err(err);
                }
            };
            let next_cursor = feed.next_cursor.clone();
            summary.pages += 1;
            summary.entries += feed.entries.len();
            if !feed.entries.is_empty() {
                absorbed_any = true;
            }
            self.index.apply(feed);

            match next_cursor {
                Some(cursor) => {
                    if self.cursor.as_deref() == Some(cursor.as_str()) {
                        break;
                    }
                    self.cursor = Some(cursor);
                }
                None => break,
            }
        }

        if absorbed_any {
            self.kill_matching_sessions(session_registry);
        }

        Ok(summary)
    }

    fn kill_matching_sessions(&self, session_registry: Option<&SessionRegistry>) {
        let Some(registry) = session_registry else {
            return;
        };
        let now = utc_now();
        let killed = self.index.with_index(|index| {
            registry.kill_revoked_oidc_sessions(&self.provider_name, index, now)
        });
        if killed > 0 {
            tracing::info!(
                provider = %self.provider_name,
                killed,
                "terminated live OIDC sessions covered by revocation feed"
            );
        }
    }

    async fn fetch_page(&self, since: Option<&str>) -> Result<Feed, RevocationFetchError> {
        let mut parsed = Url::parse(&self.url).map_err(|_| EgressError::Malformed)?;
        if let Some(cursor) = since {
            parsed.query_pairs_mut().append_pair("since", cursor);
        }
        self.policy.check_parsed(&parsed)?;

        let response = self
            .client
            .get(parsed)
            .header("accept", "application/json")
            .send()
            .await
            .map_err(|e| match classify(&e) {
                EgressFault::TooManyRedirects(_) => RevocationFetchError::RedirectLimit,
                EgressFault::Refused(refused) => RevocationFetchError::UrlValidation(refused),
                EgressFault::Other => RevocationFetchError::HttpRequest,
            })?;

        let status = response.status();
        if !status.is_success() {
            return Err(RevocationFetchError::HttpStatus(status.as_u16()));
        }
        let body = read_bounded(response).await?;
        crate::util::bounded_json::from_slice(&body).map_err(|_| RevocationFetchError::JsonParse)
    }
}

async fn read_bounded(mut response: reqwest::Response) -> Result<Vec<u8>, RevocationFetchError> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_BODY as u64)
    {
        return Err(RevocationFetchError::BodyTooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| RevocationFetchError::HttpBody)?
    {
        if body.len() + chunk.len() > MAX_BODY {
            return Err(RevocationFetchError::BodyTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Spawn a periodic revocation poll loop registered with `loop_registry`.
pub fn spawn_revocation_poll_loop(
    mut poller: RevocationPoller,
    session_registry: Arc<SessionRegistry>,
    loop_registry: &LoopRegistry,
    shutdown: &ShutdownWatch,
) {
    crate::control::shutdown::spawn_loop(
        loop_registry,
        shutdown,
        "revocation_poll",
        ShutdownPhase::DrainingControlPlane,
        move |mut shutdown: ShutdownReceiver| async move {
            let poll_secs = poller.poll_secs.max(1);
            let mut interval = tokio::time::interval(Duration::from_secs(poll_secs));
            // Skip immediate tick only when startup priming already succeeded.
            if poller.index().as_of().is_some() {
                interval.tick().await;
            }
            loop {
                tokio::select! {
                    _ = shutdown.wait_cancelled() => return,
                    _ = interval.tick() => {}
                }
                let result = tokio::select! {
                    _ = shutdown.wait_cancelled() => return,
                    res = poller.poll_once(Some(session_registry.as_ref())) => res,
                };
                if let Err(err) = result {
                    warn!(
                        provider = %poller.provider_name,
                        host = %url_host_for_log(&poller.url),
                        error = err.category(),
                        "revocation feed poll failed — preserving cached index"
                    );
                }
            }
        },
    );
}

#[cfg(test)]
#[path = "poller_tests.rs"]
mod tests;
