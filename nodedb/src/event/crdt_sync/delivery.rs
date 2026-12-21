// SPDX-License-Identifier: BUSL-1.1

//! CRDT sync delivery: session registry + per-session push queues.
//!
//! Manages connected Lite sessions and delivers outbound deltas to them.
//! Each session has a bounded mpsc channel. The background delivery task
//! monitors channel health and removes disconnected sessions.
//!
//! **Deny by default:** a registration starts with no subscription and
//! receives nothing. A shape enters it only after the Control Plane
//! authorized the subscription. A row delta reaches a session only for a
//! collection one of its shapes names, and the session's push-time checks
//! then judge the row itself.
//!
//! **Backpressure:** a delta that finds its session's channel full is
//! dropped: the newest delta, never a queued one. The drop records the
//! collection on the session, and the session re-snapshots its shapes on it,
//! so the client does not stay diverged.
//!
//! **Definition notices:** a [`DeltaAudience::TenantAdmins`] notice has its
//! own bounded queue. A session registers that queue only while its
//! principal is a superuser or tenant admin, and the session checks the
//! privilege again at push time. A dropped notice marks its definition
//! family, and the session sends the family's full current set.
//!
//! **Locks:** the registry lock covers the session map, each session's
//! subscriptions have their own lock, and the interest index has its own.
//! The order is registry, then session subscriptions, then interest. A
//! subscription change takes the registry lock for reading only.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tracing::{debug, info, trace, warn};

use super::interest::CollectionInterest;
use super::subscriptions::{
    CollectionChange, SessionSubscriptions, SharedSubscriptions, SubscribedShape,
};
use super::types::{ControlFrame, DeliveryConfig, DeltaAudience, LiteSessionHandle, OutboundDelta};
use crate::types::DatabaseId;

/// The outcome of adding a shape to a session's registration.
#[derive(Debug, Clone, PartialEq)]
pub enum ShapeRegistration {
    /// The session has no delivery registration. Nothing changed.
    SessionNotRegistered,
    /// The registration holds the shape. `replaced` is the shape it held
    /// under the same ID before, so a failed subscription can restore it.
    Registered { replaced: Option<SubscribedShape> },
}

/// Registry of connected Lite sessions for delta delivery.
///
/// Thread-safe: `register()`, `unregister()` and the subscription updates
/// run on the Control Plane sync listener tasks. `has_subscribers()` and
/// `enqueue()` run on Event Plane consumer tasks. Both planes are tokio code,
/// and nothing here reaches the Data Plane.
pub struct CrdtSyncDelivery {
    /// session_id → session handle.
    sessions: RwLock<HashMap<String, LiteSessionHandle>>,
    /// Sessions with a shape, counted per collection.
    interest: Mutex<CollectionInterest>,
    /// Total deltas delivered (monotonic counter).
    pub deltas_delivered: std::sync::atomic::AtomicU64,
    /// Total deltas dropped due to backpressure.
    pub deltas_dropped: std::sync::atomic::AtomicU64,
    /// Total sessions registered since startup.
    pub sessions_registered: std::sync::atomic::AtomicU64,
}

impl CrdtSyncDelivery {
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            interest: Mutex::new(CollectionInterest::default()),
            deltas_delivered: std::sync::atomic::AtomicU64::new(0),
            deltas_dropped: std::sync::atomic::AtomicU64::new(0),
            sessions_registered: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub(super) fn sessions_read(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, HashMap<String, LiteSessionHandle>> {
        self.sessions.read().unwrap_or_else(|p| p.into_inner())
    }

    pub(super) fn sessions_write(
        &self,
    ) -> std::sync::RwLockWriteGuard<'_, HashMap<String, LiteSessionHandle>> {
        self.sessions.write().unwrap_or_else(|p| p.into_inner())
    }

    fn interest(&self) -> std::sync::MutexGuard<'_, CollectionInterest> {
        self.interest.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Remove a session from the map the caller holds, and release its
    /// interest. Work is linear in the session's subscribed collections.
    fn release(
        &self,
        sessions: &mut HashMap<String, LiteSessionHandle>,
        session_id: &str,
    ) -> Option<LiteSessionHandle> {
        let handle = sessions.remove(session_id)?;
        let subscriptions = handle.subscriptions.read();
        let mut interest = self.interest();
        for collection in subscriptions.subscribed_collections() {
            interest.remove(handle.tenant_id, handle.database_id, collection);
        }
        drop(interest);
        drop(subscriptions);
        Some(handle)
    }

    /// Apply `change` to one session's subscriptions and keep the interest
    /// index in step. `None` when the session is not registered. Takes the
    /// registry lock for reading only, and does constant interest work.
    fn modify<R>(
        &self,
        session_id: &str,
        change: impl FnOnce(&mut SessionSubscriptions) -> (R, CollectionChange),
    ) -> Option<R> {
        let sessions = self.sessions_read();
        let handle = sessions.get(session_id)?;
        let mut subscriptions = handle.subscriptions.write();
        let (result, moved) = change(&mut subscriptions);
        self.interest()
            .apply(handle.tenant_id, handle.database_id, &moved);
        Some(result)
    }

    /// Register a connected Lite session for delta delivery.
    ///
    /// The registration starts with no subscription, so it receives nothing
    /// until an authorized shape or held collection is added. Registering an
    /// ID again replaces the earlier registration and its subscriptions.
    ///
    /// Returns an `mpsc::Receiver<OutboundDelta>` that the session writer
    /// task drains and sends to the Lite device via WebSocket.
    ///
    /// **Architecture note:** This mpsc channel bridges Event Plane (producer)
    /// to Control Plane (consumer/session writer). This is NOT the same as the
    /// SPSC bridge or Event Bus — those cross the `Send`/`!Send` boundary into
    /// the Data Plane. Both Event Plane and Control Plane are `Send + Sync`
    /// Tokio code on the same runtime, so a standard mpsc channel is correct.
    /// The SPSC/Event Bus rules apply to Data Plane boundaries only.
    pub fn register(
        &self,
        session_id: String,
        peer_id: u64,
        tenant_id: u64,
        database_id: DatabaseId,
        config: &DeliveryConfig,
    ) -> (mpsc::Receiver<OutboundDelta>, mpsc::Receiver<ControlFrame>) {
        let (tx, rx) = mpsc::channel(config.max_queue_per_session);
        // Control-frame channel: small bounded queue. Purge
        // notifications are rare + fire-and-forget, so 32 slots is
        // plenty. If the listener can't drain fast enough the session
        // is already wedged for other reasons.
        let (control_tx, control_rx) = mpsc::channel(32);

        let handle = LiteSessionHandle {
            session_id: session_id.clone(),
            peer_id,
            tenant_id,
            database_id,
            subscriptions: Arc::new(SharedSubscriptions::default()),
            resync: Arc::new(Mutex::new(std::collections::HashSet::new())),
            admin_resync: Arc::new(Mutex::new(std::collections::HashSet::new())),
            admin_requested: Arc::new(Mutex::new(std::collections::HashSet::new())),
            sender: tx,
            control_sender: control_tx,
            admin_sender: None,
        };

        let mut sessions = self.sessions_write();
        self.release(&mut sessions, &session_id);
        sessions.insert(session_id.clone(), handle);
        drop(sessions);
        self.sessions_registered
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        info!(
            session = %session_id,
            peer_id,
            tenant_id,
            database_id = database_id.as_u64(),
            "registered Lite session for CRDT sync delivery"
        );

        (rx, control_rx)
    }

    /// Add an authorized shape to a session's registration.
    ///
    /// The caller has authorized the shape's read before this call. The shape
    /// is held before its snapshot is read, so no write between the snapshot
    /// and the registration is missed.
    pub fn subscribe_shape(
        &self,
        session_id: &str,
        shape_id: &str,
        shape: SubscribedShape,
    ) -> ShapeRegistration {
        match self.modify(session_id, |subscriptions| {
            subscriptions.insert_shape(shape_id.to_string(), shape)
        }) {
            Some(replaced) => ShapeRegistration::Registered { replaced },
            None => ShapeRegistration::SessionNotRegistered,
        }
    }

    /// Put back the shape a [`Self::subscribe_shape`] replaced, or release
    /// the shape when it replaced none. Used when the subscription failed
    /// after it was registered.
    pub fn restore_shape(
        &self,
        session_id: &str,
        shape_id: &str,
        replaced: Option<SubscribedShape>,
    ) {
        self.modify(session_id, |subscriptions| {
            let moved = match replaced {
                Some(shape) => subscriptions.insert_shape(shape_id.to_string(), shape).1,
                None => subscriptions.remove_shape(shape_id).1,
            };
            ((), moved)
        });
    }

    /// Release one shape from a session's registration. Returns the shape
    /// released, `None` when the registration held none under `shape_id`.
    pub fn unsubscribe_shape(&self, session_id: &str, shape_id: &str) -> Option<SubscribedShape> {
        self.modify(session_id, |subscriptions| {
            subscriptions.remove_shape(shape_id)
        })
        .flatten()
    }

    /// Record that a session's client stores `collection`, so a purge of the
    /// collection reaches it. The caller has authorized the principal's read
    /// of the collection. A held collection receives no row pushes.
    pub fn hold_collection(&self, session_id: &str, collection: &str) -> bool {
        self.modify(session_id, |subscriptions| {
            (subscriptions.hold(collection), CollectionChange::default())
        })
        .unwrap_or(false)
    }

    /// The session's subscription state. `None` when the session is not
    /// registered.
    pub fn subscriptions(&self, session_id: &str) -> Option<Arc<SharedSubscriptions>> {
        self.sessions_read()
            .get(session_id)
            .map(|handle| Arc::clone(&handle.subscriptions))
    }

    /// Take the collections whose deltas the session's full queue dropped.
    /// The caller re-snapshots the session's shapes on them.
    pub fn take_resync(&self, session_id: &str) -> Vec<String> {
        let sessions = self.sessions_read();
        let Some(handle) = sessions.get(session_id) else {
            return Vec::new();
        };
        let mut resync = handle.resync.lock().unwrap_or_else(|p| p.into_inner());
        resync.drain().collect()
    }

    /// Mark `collection` for the session's resync again: a resync that did
    /// not complete, or that this wake had no room for.
    pub fn mark_resync(&self, session_id: &str, collection: &str) {
        let sessions = self.sessions_read();
        if let Some(handle) = sessions.get(session_id) {
            mark(&handle.resync, collection);
        }
    }

    /// Unregister a disconnected Lite session.
    ///
    /// The mpsc sender is dropped, which signals the receiver.
    pub fn unregister(&self, session_id: &str) {
        let mut sessions = self.sessions_write();
        if self.release(&mut sessions, session_id).is_some() {
            debug!(session = %session_id, "unregistered Lite session from CRDT sync delivery");
        }
    }

    /// Whether any connected session has a shape on this exact collection.
    ///
    /// One map lookup: a write to a collection no session subscribes to is
    /// skipped before it is packaged.
    pub fn has_subscribers(
        &self,
        tenant_id: u64,
        database_id: DatabaseId,
        collection: &str,
    ) -> bool {
        self.interest().any(tenant_id, database_id, collection)
    }

    /// Enqueue an outbound delta for delivery to all matching sessions.
    ///
    /// A session must match the delta's tenant and database. A
    /// [`DeltaAudience::Subscribers`] delta also needs a shape of the session
    /// on its collection, and goes to the session's row queue. A
    /// [`DeltaAudience::TenantAdmins`] notice goes to the admin queue of every
    /// session of the scope that registered one, and the session's push-time
    /// check admits it only for a superuser or tenant admin. Uses `try_send`
    /// (non-blocking): a delta that finds its queue full is dropped, and the
    /// drop marks the collection for the session's resync.
    pub fn enqueue(&self, delta: OutboundDelta) {
        let sessions = self.sessions_read();

        for session in sessions.values() {
            if session.tenant_id != delta.tenant_id || session.database_id != delta.database_id {
                continue;
            }
            let (sender, marks) = match delta.audience {
                DeltaAudience::Subscribers => {
                    if !session.subscriptions.read().subscribes(&delta.collection) {
                        continue;
                    }
                    (&session.sender, &session.resync)
                }
                DeltaAudience::TenantAdmins => match session.admin_sender.as_ref() {
                    Some(sender) => (sender, &session.admin_resync),
                    None => continue,
                },
            };

            match sender.try_send(delta.clone()) {
                Ok(()) => {
                    self.deltas_delivered
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    self.deltas_dropped
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    mark(marks, &delta.collection);
                    warn!(
                        session = %session.session_id,
                        collection = %delta.collection,
                        "CRDT sync channel full: newest delta dropped, collection marked for resync"
                    );
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    // Session disconnected — will be cleaned up by prune task.
                    trace!(
                        session = %session.session_id,
                        "CRDT sync channel closed (session disconnected)"
                    );
                }
            }
        }
    }

    /// Number of currently registered sessions.
    pub fn session_count(&self) -> usize {
        self.sessions_read().len()
    }

    /// Remove sessions with closed channels (disconnected Lite devices).
    fn prune_closed(&self) {
        let mut sessions = self.sessions_write();
        let closed: Vec<String> = sessions
            .iter()
            .filter(|(_, handle)| handle.sender.is_closed())
            .map(|(id, _)| id.clone())
            .collect();
        for session_id in &closed {
            self.release(&mut sessions, session_id);
        }
        if !closed.is_empty() {
            debug!(pruned = closed.len(), "pruned disconnected Lite sessions");
        }
    }
}

/// Add `collection` to a session's resync marks.
pub(super) fn mark(marks: &Mutex<std::collections::HashSet<String>>, collection: &str) {
    let mut marks = marks.lock().unwrap_or_else(|p| p.into_inner());
    // A full queue marks on every dropped delta, so the common case is a mark
    // already present and allocates nothing.
    if !marks.contains(collection) {
        marks.insert(collection.to_string());
    }
}

impl Default for CrdtSyncDelivery {
    fn default() -> Self {
        Self::new()
    }
}

/// Spawn the background delivery maintenance task.
///
/// Periodically prunes disconnected sessions. The actual delivery happens
/// via `enqueue()` which uses `try_send` — no separate drain loop needed
/// since mpsc channels deliver immediately.
pub fn spawn_delivery_task(
    delivery: Arc<CrdtSyncDelivery>,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        debug!("CRDT sync delivery task started");
        let prune_interval = Duration::from_secs(10);

        loop {
            tokio::select! {
                _ = tokio::time::sleep(prune_interval) => {
                    delivery.prune_closed();
                }
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        debug!("CRDT sync delivery task shutting down");
                        return;
                    }
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "delivery_tests.rs"]
mod tests;
