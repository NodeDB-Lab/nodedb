// SPDX-License-Identifier: BUSL-1.1

//! Log output format selection (text vs JSON).

use serde::{Deserialize, Serialize};

/// Log output format selection.
///
/// Serializes as lowercase strings `"text"` and `"json"`. Any other value is
/// rejected by serde at deserialization time — there is no silent fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable, coloured output (default).
    #[default]
    Text,
    /// Structured JSON lines, suitable for log aggregators.
    Json,
}

#[cfg(test)]
#[path = "log_format_tests.rs"]
mod tests;
