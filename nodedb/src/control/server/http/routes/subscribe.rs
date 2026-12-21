// SPDX-License-Identifier: BUSL-1.1

//! Live query subscriptions via WebSocket.
//!
//! HTTP upgrade to WebSocket. Client sends a query filter (collection +
//! optional predicates). Server evaluates each committed mutation against
//! the filter and pushes matching changes in real-time.
//!
//! Protocol:
//! 1. Client → `{ "collection": "orders", "filter": {"status": "pending"} }`
//! 2. Server → `{ "event": "INSERT", "doc_id": "o42", "lsn": 100 }` (per change)
//! 3. Client → `{ "ack": 100 }` (optional, for at-least-once delivery)

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::control::change_stream::ChangeEvent;
use crate::types::TenantId;

/// Client subscription request.
#[derive(Debug, Clone, Deserialize)]
pub struct SubscriptionRequest {
    /// Collection to watch.
    pub collection: String,
    /// Optional field-level filter (JSON object).
    /// Only events matching ALL filter fields are delivered.
    #[serde(default)]
    pub filter: Option<serde_json::Value>,
    /// Optional tenant scope override (superuser only).
    #[serde(default)]
    pub tenant_id: Option<u64>,
}

/// Server-to-client change notification.
#[derive(Debug, Clone, Serialize)]
pub struct ChangeNotification {
    /// Type of mutation.
    pub event: String,
    /// Affected document ID.
    pub doc_id: String,
    /// Collection name.
    pub collection: String,
    /// WAL LSN of the mutation.
    pub lsn: u64,
    /// Timestamp (epoch milliseconds).
    pub timestamp_ms: u64,
}

impl From<&ChangeEvent> for ChangeNotification {
    fn from(e: &ChangeEvent) -> Self {
        Self {
            event: e.operation.as_str().to_string(),
            doc_id: e.document_id.to_string(),
            collection: e.collection.clone(),
            lsn: e.lsn.as_u64(),
            timestamp_ms: e.timestamp_ms,
        }
    }
}

/// Tracks active subscriptions across all WebSocket connections.
pub struct SubscriptionManager {
    /// Total subscriptions created (monotonic counter for IDs).
    next_id: AtomicU64,
    /// Active subscription count.
    active: AtomicU64,
    /// Total events delivered across all subscriptions.
    events_delivered: AtomicU64,
    /// Total events dropped due to slow consumers.
    events_dropped: AtomicU64,
}

impl Default for SubscriptionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionManager {
    pub fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            active: AtomicU64::new(0),
            events_delivered: AtomicU64::new(0),
            events_dropped: AtomicU64::new(0),
        }
    }

    /// Register a new subscription.
    pub fn register(&self) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.active.fetch_add(1, Ordering::Relaxed);
        debug!(id, "subscription registered");
        id
    }

    /// Unregister a subscription (client disconnected).
    pub fn unregister(&self, id: u64) {
        self.active.fetch_sub(1, Ordering::Relaxed);
        debug!(id, "subscription unregistered");
    }

    /// Record that an event was delivered to a subscriber.
    pub fn record_delivery(&self) {
        self.events_delivered.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that an event was dropped (slow consumer).
    pub fn record_drop(&self) {
        self.events_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Number of active subscriptions.
    pub fn active_count(&self) -> u64 {
        self.active.load(Ordering::Relaxed)
    }

    /// Total events delivered.
    pub fn events_delivered(&self) -> u64 {
        self.events_delivered.load(Ordering::Relaxed)
    }

    /// Total events dropped.
    pub fn events_dropped(&self) -> u64 {
        self.events_dropped.load(Ordering::Relaxed)
    }
}

/// Check if a change event matches a subscription's filter.
///
/// If no filter is set, all events for the collection and tenant match.
/// If a filter is set, it must be a JSON object and every key/value pair must
/// match `event.after` (shallow JSON equality); events without an `after`
/// object do not match a non-empty filter.
pub fn matches_filter(
    event: &ChangeEvent,
    collection: &str,
    tenant_id: TenantId,
    filter: Option<&serde_json::Value>,
) -> bool {
    if event.collection != collection {
        return false;
    }
    if event.tenant_id != tenant_id {
        return false;
    }
    let Some(filter) = filter else {
        return true;
    };
    let Some(predicates) = filter.as_object() else {
        return false;
    };
    if predicates.is_empty() {
        return true;
    }
    let Some(doc) = event.after.as_ref().and_then(|v| v.as_object()) else {
        return false;
    };
    predicates.iter().all(|(k, v)| doc.get(k) == Some(v))
}

#[cfg(test)]
#[path = "subscribe_tests.rs"]
mod tests;
