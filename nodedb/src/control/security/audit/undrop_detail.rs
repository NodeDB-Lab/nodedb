// SPDX-License-Identifier: BUSL-1.1

//! Structured detail body for `UNDROP COLLECTION` audit records.
//!
//! Serialized as JSON into the `AuditEntry::detail` field. SIEM /
//! compliance consumers filter on `owner_user_missing` without
//! string-scraping a human-readable message.

/// Stage of the UNDROP workflow this record describes.
///
/// A well-formed UNDROP always produces two records: one at `Requested`
/// (before the raft propose) and one at `Completed` (after the log
/// index is known). If the process crashes between them, the
/// `Requested` record alone is enough to reconstruct that an UNDROP
/// was attempted with the owner-missing flag visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UndropStage {
    Requested,
    Completed,
}

/// Structured detail for an `UNDROP COLLECTION` audit record under
/// `AuditEvent::AdminAction`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UndropAuditDetail {
    /// Always "undrop_collection"; kept as owned `String` for
    /// round-trip deserialization (no borrowed fields).
    pub action: String,
    pub collection: String,
    pub stage: UndropStage,
    /// Raft log index assigned at propose time. `None` on the
    /// `Requested` record (not yet proposed) or on the single-node
    /// direct-write fallback (log_index = 0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_index: Option<u64>,
    /// The preserved owner user was absent from `credentials` at UNDROP
    /// time. Admin-only path took effect and SIEM consumers must flag
    /// this for post-hoc review.
    pub owner_user_missing: bool,
}

impl UndropAuditDetail {
    pub fn new(
        collection: impl Into<String>,
        stage: UndropStage,
        owner_user_missing: bool,
    ) -> Self {
        Self {
            action: "undrop_collection".to_string(),
            collection: collection.into(),
            stage,
            log_index: None,
            owner_user_missing,
        }
    }

    pub fn with_log_index(mut self, log_index: u64) -> Self {
        self.log_index = Some(log_index);
        self
    }

    /// Serialize to the JSON string that lands in `AuditEntry::detail`.
    /// sonic_rs per the project-wide runtime-JSON rule.
    pub fn to_json(&self) -> String {
        sonic_rs::to_string(self).unwrap_or_else(|_| {
            // Infallible for a flat struct of primitives; the fallback
            // exists so this helper never panics at an audit site.
            format!(
                "{{\"action\":\"undrop_collection\",\"collection\":\"{}\",\"owner_user_missing\":{}}}",
                self.collection.replace('"', "\\\""),
                self.owner_user_missing
            )
        })
    }
}

#[cfg(test)]
#[path = "undrop_detail_tests.rs"]
mod tests;
