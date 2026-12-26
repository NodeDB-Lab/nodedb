// SPDX-License-Identifier: BUSL-1.1

//! Webhook delivery configuration types.

/// Webhook delivery configuration for a change stream.
///
/// When set on a stream, the Event Plane spawns a background task that
/// POSTs each event to the configured URL with retry and DLQ.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct WebhookConfig {
    /// Target URL to POST events to.
    pub url: String,
    /// Maximum retry attempts before DLQ. Default: 3.
    pub max_retries: u32,
    /// Per-request timeout in seconds. Default: 5.
    pub timeout_secs: u64,
    /// Optional custom headers (key → value).
    pub headers: Vec<(String, String)>,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            max_retries: 3,
            timeout_secs: 5,
            headers: Vec::new(),
        }
    }
}

impl WebhookConfig {
    pub fn is_configured(&self) -> bool {
        !self.url.is_empty()
    }
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
