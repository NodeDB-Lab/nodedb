// SPDX-License-Identifier: BUSL-1.1

//! The durable `AuditEntry` record + SHA-256 hash-chain linking.

use std::time::SystemTime;

use nodedb_types::DatabaseId;

use crate::types::TenantId;

use super::event::AuditEvent;

/// Security-relevant audit event.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct AuditEntry {
    /// Monotonic sequence number within this node.
    pub seq: u64,
    /// UTC timestamp (microseconds since epoch).
    pub timestamp_us: u64,
    /// Event category.
    pub event: AuditEvent,
    /// Tenant context (if applicable).
    pub tenant_id: Option<TenantId>,
    /// Database context (if applicable). `None` for cluster-scoped events.
    #[serde(default)]
    pub database_id: Option<DatabaseId>,
    /// Authenticated user ID (from AuthContext). Empty for unauthenticated.
    #[serde(default)]
    pub auth_user_id: String,
    /// Authenticated username (for display/audit trail).
    #[serde(default)]
    pub auth_user_name: String,
    /// Session ID (for audit correlation across events).
    #[serde(default)]
    pub session_id: String,
    /// Source IP or node identifier.
    pub source: String,
    /// Human-readable detail.
    pub detail: String,
    /// SHA-256 hash of the previous entry (hex). Empty for first entry.
    pub prev_hash: String,
}

/// Compute SHA-256 hash of an audit entry for chain linking.
///
/// Canonical byte layout (to reproduce hashes from raw entries):
///   prev_hash_utf8 | seq_le8 | timestamp_us_le8 | event_discriminant_u8
///   | zerompk(event_payload) | auth_user_id_utf8 | auth_user_name_utf8
///   | session_id_utf8 | source_utf8 | detail_utf8
///
/// Each field is fed as a distinct `hasher.update()` call with no length
/// prefix or separator — the discriminant byte uniquely distinguishes
/// all variant payloads, making ambiguity impossible.
/// `event_payload` = zerompk serialization of the `AuditEvent` variant
/// (the same encoding used by zerompk::ToMessagePack derive).
pub(crate) fn hash_entry(entry: &AuditEntry) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(entry.prev_hash.as_bytes());
    hasher.update(entry.seq.to_le_bytes());
    hasher.update(entry.timestamp_us.to_le_bytes());
    hasher.update([entry.event.discriminant()]);
    // zerompk canonical bytes for the event variant payload (stable across Debug changes).
    let event_bytes = zerompk::to_msgpack_vec(&entry.event).unwrap_or_default();
    hasher.update(&event_bytes);
    hasher.update(entry.auth_user_id.as_bytes());
    hasher.update(entry.auth_user_name.as_bytes());
    hasher.update(entry.session_id.as_bytes());
    if let Some(db) = entry.database_id {
        hasher.update(db.as_u64().to_le_bytes());
    }
    hasher.update(entry.source.as_bytes());
    hasher.update(entry.detail.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub(crate) fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

#[cfg(test)]
#[path = "entry_tests.rs"]
mod tests;
