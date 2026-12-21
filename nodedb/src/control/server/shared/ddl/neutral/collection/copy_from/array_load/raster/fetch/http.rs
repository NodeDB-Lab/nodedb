// SPDX-License-Identifier: BUSL-1.1

//! `HttpRange`: byte-range reads of an `http(s)://` raster.
//!
//! Each range is one `GET` with a `Range` header. The answer must be `206`
//! with a `Content-Range` that starts where the range starts and names the
//! same total length every time. The first strong `ETag` is pinned and sent
//! as `If-Match` on every later request, so a file that changes mid-load
//! fails with `55000` instead of mixing two versions. A server that ignores
//! the range (`200`) is refused: the load reads ranges only. The client is
//! the egress client: every URL and redirect hop passes the egress policy,
//! and every resolved address is checked at connect time.
//!
//! Messages name the URL without its query, so a signature in the query
//! never reaches an error or a log line.

use nodedb_raster::ByteRange;
use reqwest::StatusCode;
use reqwest::header::{CONTENT_RANGE, ETAG, IF_MATCH, RANGE};
use zeroize::Zeroizing;

use super::error::FetchError;
use super::pin::{ObjectVersion, PinnedObject};
use super::traits::{RangeFetch, fetch_bounded};
use crate::control::security::egress::{EgressFault, classify};

/// How a request authenticates.
pub enum HttpAuth {
    None,
    /// `Authorization: Bearer <token>`.
    Bearer(Zeroizing<String>),
    /// A shared access signature appended to the URL query.
    Sas(Zeroizing<String>),
}

/// One remote object read with HTTP range requests.
pub struct HttpRange {
    client: reqwest::Client,
    url: reqwest::Url,
    bearer: Option<Zeroizing<String>>,
    name: String,
    pinned: PinnedObject,
}

impl HttpRange {
    /// Read `url` with `client`, authenticating with `auth`. The caller
    /// checked `url` against the egress policy.
    pub fn new(client: reqwest::Client, url: reqwest::Url, auth: HttpAuth) -> Self {
        let name = display_name(&url);
        let (url, bearer) = match auth {
            HttpAuth::None => (url, None),
            HttpAuth::Bearer(token) => (url, Some(token)),
            HttpAuth::Sas(token) => (with_sas(url, &token), None),
        };
        Self {
            client,
            url,
            bearer,
            name,
            pinned: PinnedObject::new(),
        }
    }

    /// The bytes of `range`, fewer where the object ends.
    pub async fn fetch_one(&self, range: ByteRange) -> Result<Option<Vec<u8>>, FetchError> {
        if range.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let mut request = self
            .client
            .get(self.url.clone())
            .header(RANGE, format!("bytes={}-{}", range.start, range.end - 1));
        if let Some(etag) = self.pinned.etag()
            && !etag.starts_with("W/")
        {
            request = request.header(IF_MATCH, etag);
        }
        if let Some(token) = &self.bearer {
            request = request.bearer_auth(token.as_str());
        }
        let response = request.send().await.map_err(|e| self.send_error(e))?;
        let status = response.status();
        match status {
            StatusCode::PARTIAL_CONTENT => self.read_partial(range, response).await.map(Some),
            StatusCode::RANGE_NOT_SATISFIABLE => {
                if let Some(total) = header_text(&response, CONTENT_RANGE)
                    .and_then(|v| v.strip_prefix("bytes */").and_then(|t| t.parse().ok()))
                {
                    self.pinned.pin(
                        &self.name,
                        ObjectVersion {
                            size: total,
                            etag: self.pinned.etag().map(str::to_string),
                        },
                    )?;
                }
                Ok(Some(Vec::new()))
            }
            StatusCode::PRECONDITION_FAILED => Err(self.changed("its ETag no longer matches")),
            StatusCode::NOT_FOUND | StatusCode::GONE => Err(FetchError::NotFound {
                source_name: self.name.clone(),
            }),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(FetchError::Unauthorized {
                source_name: self.name.clone(),
                status: status.as_u16(),
            }),
            StatusCode::OK => Err(FetchError::RangeIgnored {
                source_name: self.name.clone(),
                status: status.as_u16(),
            }),
            other => Err(FetchError::Status {
                source_name: self.name.clone(),
                status: other.as_u16(),
            }),
        }
    }

    /// The body of a `206` for `range`, checked against its
    /// `Content-Range` and the pinned object.
    async fn read_partial(
        &self,
        range: ByteRange,
        mut response: reqwest::Response,
    ) -> Result<Vec<u8>, FetchError> {
        let content_range = header_text(&response, CONTENT_RANGE)
            .ok_or_else(|| self.protocol("a 206 answer has no Content-Range"))?;
        let (first, last, total) = parse_content_range(&content_range)
            .ok_or_else(|| self.protocol("a 206 answer has a malformed Content-Range"))?;
        if first != range.start || last >= range.end || last < first {
            return Err(self.protocol(format!(
                "asked for bytes {}-{}, the server sent {first}-{last}",
                range.start,
                range.end - 1
            )));
        }
        let etag = header_text(&response, ETAG);
        self.pinned
            .pin(&self.name, ObjectVersion { size: total, etag })?;
        let expected = usize::try_from(last - first + 1)
            .map_err(|_| self.protocol("the answer exceeds the address space"))?;
        let mut body = Vec::with_capacity(expected);
        while let Some(chunk) = response.chunk().await.map_err(|e| self.send_error(e))? {
            if body.len() + chunk.len() > expected {
                return Err(self.protocol(format!(
                    "the server sent more than the {expected} bytes its Content-Range names"
                )));
            }
            body.extend_from_slice(&chunk);
        }
        if body.len() != expected {
            return Err(self.protocol(format!(
                "the server sent {} of the {expected} bytes its Content-Range names",
                body.len()
            )));
        }
        Ok(body)
    }

    fn changed(&self, what: &str) -> FetchError {
        FetchError::Changed {
            source_name: self.name.clone(),
            what: what.to_string(),
        }
    }

    fn protocol(&self, what: impl Into<String>) -> FetchError {
        FetchError::Protocol {
            source_name: self.name.clone(),
            what: what.into(),
        }
    }

    /// The error of a failed send or body read, with the URL removed.
    fn send_error(&self, error: reqwest::Error) -> FetchError {
        classify_send_error(self.name.clone(), error)
    }
}

/// Map a reqwest error to `FetchError`, preserving egress-policy refusals and
/// redirect-limit errors while stripping the URL from network messages.
pub(super) fn classify_send_error(source_name: String, error: reqwest::Error) -> FetchError {
    match classify(&error) {
        EgressFault::Refused(error) => FetchError::Egress { source_name, error },
        EgressFault::TooManyRedirects(max) => FetchError::Protocol {
            source_name,
            what: format!("more than {max} redirects"),
        },
        EgressFault::Other => FetchError::Network {
            source_name,
            what: error.without_url().to_string(),
        },
    }
}

impl RangeFetch for HttpRange {
    async fn fetch(&self, ranges: &[ByteRange]) -> Result<Vec<Option<Vec<u8>>>, FetchError> {
        fetch_bounded(ranges, |range| self.fetch_one(range)).await
    }
}

/// `bytes <first>-<last>/<total>`. A `*` total is refused: the load pins
/// the total length.
fn parse_content_range(value: &str) -> Option<(u64, u64, u64)> {
    let rest = value.trim().strip_prefix("bytes ")?;
    let (span, total) = rest.split_once('/')?;
    let (first, last) = span.split_once('-')?;
    Some((
        first.trim().parse().ok()?,
        last.trim().parse().ok()?,
        total.trim().parse().ok()?,
    ))
}

fn header_text(response: &reqwest::Response, name: reqwest::header::HeaderName) -> Option<String> {
    response
        .headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

/// The URL without its query, fragment or user info.
pub(crate) fn display_name(url: &reqwest::Url) -> String {
    let mut shown = url.clone();
    shown.set_query(None);
    shown.set_fragment(None);
    // Clearing user info fails only for a URL that cannot hold any.
    let _cleared = shown.set_username("").and(shown.set_password(None));
    shown.to_string()
}

/// `url` with the signature `token` appended to its query.
fn with_sas(mut url: reqwest::Url, token: &str) -> reqwest::Url {
    let token = token.trim_start_matches('?');
    let query = match url.query() {
        Some(existing) if !existing.is_empty() => format!("{existing}&{token}"),
        Some(_) | None => token.to_string(),
    };
    url.set_query(Some(&query));
    url
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
