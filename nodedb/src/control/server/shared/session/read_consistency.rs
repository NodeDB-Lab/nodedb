// SPDX-License-Identifier: BUSL-1.1

//! Session-level `ReadConsistency` — wire `SET` / `SHOW` for the
//! `default_read_consistency` session parameter.
//!
//! Accepted values:
//!
//! - `'strong'`
//! - `'bounded_staleness:<secs>'` or `'bounded_staleness:<secs>s'`
//! - `'eventual'`
//!
//! The value is stored as a plain string in the session parameter
//! map. This module provides the typed parse + accessor.

use super::connection::SessionId;
use std::time::Duration;

use crate::types::ReadConsistency;

use super::store::SessionStore;

/// Session parameter key.
pub const PARAM_KEY: &str = "default_read_consistency";

/// Parse a user-supplied string into a `ReadConsistency`. Returns
/// `None` on unrecognised input so the caller can return a helpful
/// error message.
pub fn parse_value(value: &str) -> Option<ReadConsistency> {
    let lower = value.trim().to_lowercase();
    match lower.as_str() {
        "strong" => Some(ReadConsistency::Strong),
        "eventual" => Some(ReadConsistency::Eventual),
        _ => {
            let stripped = lower.strip_prefix("bounded_staleness:")?;
            let secs_str = stripped.trim_end_matches('s').trim();
            let secs: f64 = secs_str.parse().ok()?;
            if !secs.is_finite() || secs <= 0.0 {
                return None;
            }
            let duration = Duration::try_from_secs_f64(secs).ok()?;
            Some(ReadConsistency::BoundedStaleness(duration))
        }
    }
}

/// The level a request field names, `Strong` when the request names none.
///
/// A level this cannot parse is refused: reading at another level than the one
/// the client named returns data it did not ask for.
pub fn parse_request_field(value: Option<&str>) -> crate::Result<ReadConsistency> {
    let Some(value) = value else {
        return Ok(ReadConsistency::Strong);
    };
    parse_value(value).ok_or_else(|| crate::Error::BadRequest {
        detail: format!(
            "invalid read_consistency '{value}'; send strong, eventual or \
             bounded_staleness:<secs>, or omit the field"
        ),
    })
}

/// Format a `ReadConsistency` back into the canonical string form
/// so `SHOW default_read_consistency` returns something parseable.
pub fn format_value(rc: &ReadConsistency) -> String {
    match rc {
        ReadConsistency::Strong => "strong".to_string(),
        ReadConsistency::Eventual => "eventual".to_string(),
        ReadConsistency::BoundedStaleness(d) => {
            format!("bounded_staleness:{}s", d.as_secs_f64())
        }
    }
}

impl SessionStore {
    /// Resolve the effective `ReadConsistency` for a session. Falls
    /// back to `Strong` if the parameter is unset or unparseable.
    pub fn read_consistency(&self, addr: impl Into<SessionId>) -> ReadConsistency {
        self.get_parameter(addr, PARAM_KEY)
            .and_then(|v| parse_value(&v))
            .unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "read_consistency_tests.rs"]
mod tests;
