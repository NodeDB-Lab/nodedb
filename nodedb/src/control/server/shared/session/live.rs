// SPDX-License-Identifier: BUSL-1.1

//! LIVE SELECT subscription methods on SessionStore.

use crate::control::change_stream::{ChangeCursor, CursorStep, SequencedChangeEvent, Subscription};

use super::connection::SessionId;
use super::store::SessionStore;

const LIVE_RESET_REQUIRED_LAGGED_PREFIX: &str = "RESET_REQUIRED:lagged:";
const LIVE_RESET_REQUIRED_CONTINUITY: &str = "RESET_REQUIRED:continuity";

/// Per-session LIVE state. Keeping the cursor beside its subscription makes
/// the continuity contract explicit and prevents accidental tuple-field swaps.
pub struct LiveSubscription {
    pub id: u64,
    pub channel: String,
    pub database_id: crate::types::DatabaseId,
    pub collection: String,
    pub subscription: Subscription,
    cursor: ChangeCursor,
}

impl LiveSubscription {
    fn new(channel: String, subscription: Subscription) -> Self {
        let id = subscription.id;
        let cursor = subscription.start_cursor().clone();
        let database_id = subscription
            .database_filter()
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let collection = subscription.collection_filter.clone().unwrap_or_default();
        Self {
            id,
            channel,
            database_id,
            collection,
            subscription,
            cursor,
        }
    }

    /// Advance the cursor past a new event. A LIVE subscription filters the
    /// stream, so gaps between the positions it sees are legitimate. An
    /// event the cursor covers is queued overlap and is skipped. A gap in
    /// this node's feed above the cursor requires a reset.
    fn accept(&mut self, event: SequencedChangeEvent) -> LiveCursorResult {
        match self.cursor.accept(&event) {
            CursorStep::Deliver => LiveCursorResult::Deliver(event),
            CursorStep::Skip => LiveCursorResult::Skip,
            CursorStep::Reset => LiveCursorResult::Reset,
        }
    }
}

enum LiveCursorResult {
    Deliver(SequencedChangeEvent),
    Skip,
    Reset,
}

/// The payload preserves the established `OPERATION:document_id` prefix.
/// New clients can parse the appended `;cursor=<opaque ChangeCursor>` suffix
/// to persist a precise delivery position without interpreting the token.
fn live_payload(event: &SequencedChangeEvent, cursor: &ChangeCursor) -> String {
    format!(
        "{}:{};cursor={}",
        event.operation.as_str(),
        event.document_id,
        cursor
    )
}

impl SessionStore {
    /// Store a LIVE SELECT subscription for a connection.
    ///
    /// `channel` is the notification channel name (e.g., "live_orders").
    pub fn add_live_subscription(
        &self,
        addr: impl Into<SessionId>,
        channel: String,
        sub: crate::control::change_stream::Subscription,
    ) {
        self.write_session(addr, |session| {
            session
                .live_subscriptions
                .push(LiveSubscription::new(channel, sub));
        });
    }

    /// Drain pending change events from all LIVE SELECT subscriptions
    /// for a connection. Returns `(channel, payload)` pairs ready to be
    /// sent as pgwire `NotificationResponse` messages.
    ///
    /// Non-blocking: uses `try_recv` to avoid waiting. Called between
    /// queries to deliver notifications in the PostgreSQL standard way.
    pub fn drain_live_notifications(&self, addr: impl Into<SessionId>) -> Vec<(String, String)> {
        self.drain_live_notifications_filtered(addr, |_, _, _| true)
    }

    /// Drain pending change events from all LIVE SELECT subscriptions for a
    /// connection, emitting only events for which
    /// `allow_event(database_id, collection, event)` returns `true`.
    ///
    /// Dropped events are skipped silently while still advancing the cursor.
    /// Non-blocking: uses `try_recv` to avoid waiting.
    pub fn drain_live_notifications_filtered<F>(
        &self,
        addr: impl Into<SessionId>,
        mut allow_event: F,
    ) -> Vec<(String, String)>
    where
        F: FnMut(
            crate::types::DatabaseId,
            &str,
            &crate::control::change_stream::ChangeEvent,
        ) -> bool,
    {
        self.write_session(addr, |session| {
            let mut notifications = Vec::new();
            let mut index = 0;
            while index < session.live_subscriptions.len() {
                let mut remove_subscription = false;
                {
                    let live = &mut session.live_subscriptions[index];
                    // Non-blocking drain: collect all pending events while
                    // preserving and validating their publication cursors.
                    loop {
                        match live.subscription.try_recv_sequenced() {
                            Ok(event) => match live.accept(event) {
                                LiveCursorResult::Deliver(event) => {
                                    if allow_event(
                                        live.database_id,
                                        &live.collection,
                                        event.event(),
                                    ) {
                                        notifications.push((
                                            live.channel.clone(),
                                            live_payload(&event, &live.cursor),
                                        ));
                                    }
                                }
                                LiveCursorResult::Skip => {}
                                LiveCursorResult::Reset => {
                                    tracing::warn!(
                                        channel = live.channel.as_str(),
                                        "LIVE SELECT cursor discontinuity — reset required"
                                    );
                                    notifications.push((
                                        live.channel.clone(),
                                        LIVE_RESET_REQUIRED_CONTINUITY.into(),
                                    ));
                                    remove_subscription = true;
                                    break;
                                }
                            },
                            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
                            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(n)) => {
                                tracing::warn!(
                                    channel = live.channel.as_str(),
                                    lagged = n,
                                    "LIVE SELECT subscription lagged — reset required"
                                );
                                notifications.push((
                                    live.channel.clone(),
                                    format!("{LIVE_RESET_REQUIRED_LAGGED_PREFIX}{n}"),
                                ));
                                remove_subscription = true;
                                break;
                            }
                            Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {
                                remove_subscription = true;
                                break;
                            }
                        }
                    }
                }
                if remove_subscription {
                    session.live_subscriptions.remove(index);
                } else {
                    index += 1;
                }
            }
            notifications
        })
        .unwrap_or_default()
    }

    /// Check if a connection has any active LIVE SELECT subscriptions.
    pub fn has_live_subscriptions(&self, addr: impl Into<SessionId>) -> bool {
        self.read_session(addr, |s| !s.live_subscriptions.is_empty())
            .unwrap_or(false)
    }

    /// Cancel a single LIVE SELECT subscription by ID, returning `true` if a
    /// matching subscription was removed and dropped.
    pub fn cancel_live_subscription(&self, addr: impl Into<SessionId>, sub_id: u64) -> bool {
        self.write_session(addr, |session| {
            let Some(pos) = session
                .live_subscriptions
                .iter()
                .position(|live| live.id == sub_id)
            else {
                return false;
            };
            session.live_subscriptions.remove(pos);
            true
        })
        .unwrap_or(false)
    }

    /// Unique `(database_id, collection)` targets of all active LIVE SELECT
    /// subscriptions for a connection. Releases the session lock immediately so
    /// callers can run async authorization checks without holding any guard.
    pub fn live_subscription_targets(
        &self,
        addr: impl Into<SessionId>,
    ) -> Vec<(crate::types::DatabaseId, String)> {
        self.read_session(addr, |s| {
            let mut targets = Vec::with_capacity(s.live_subscriptions.len());
            for live in &s.live_subscriptions {
                let target = (live.database_id, live.collection.clone());
                if !targets.contains(&target) {
                    targets.push(target);
                }
            }
            targets
        })
        .unwrap_or_default()
    }

    /// Remove and drop all LIVE SELECT subscriptions matching `disallowed`
    /// `(database_id, collection)` pairs, returning their channel names.
    pub fn remove_live_subscriptions_for(
        &self,
        addr: impl Into<SessionId>,
        disallowed: &[(crate::types::DatabaseId, String)],
    ) -> Vec<String> {
        self.write_session(addr, |session| {
            let mut removed_channels = Vec::new();
            let mut index = 0;
            while index < session.live_subscriptions.len() {
                let is_disallowed = {
                    let live = &session.live_subscriptions[index];
                    disallowed
                        .iter()
                        .any(|(db, coll)| *db == live.database_id && *coll == live.collection)
                };
                if is_disallowed {
                    let removed = session.live_subscriptions.remove(index);
                    removed_channels.push(removed.channel);
                } else {
                    index += 1;
                }
            }
            removed_channels
        })
        .unwrap_or_default()
    }
}

#[cfg(test)]
#[path = "live_tests.rs"]
mod tests;
