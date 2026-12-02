// SPDX-License-Identifier: BUSL-1.1

//! [`ArrayDeliveryRegistry`] — per-session bounded mpsc channels for
//! outbound array CRDT frames.
//!
//! Architecture mirror of `event::crdt_sync::CrdtSyncDelivery` for the
//! array sync outbound path. Each connected Lite session registers a
//! receiver here on authenticate; the WebSocket send loop drains it.
//!
//! Both the registry and the channels live entirely on the Control Plane
//! (Tokio, `Send + Sync`). No Data Plane or Event Bus crossing.

use std::collections::HashMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use super::lag::{LagSet, LaggedArrays};

/// Capacity of each session's outbound frame channel.
///
/// Large enough to buffer a burst of ops after reconnect without OOM
/// risk. A frame that finds the channel full is refused, and the session
/// recovers its array with a catch-up once the channel drains.
const CHANNEL_CAPACITY: usize = 1_024;

/// An encoded binary frame ready to write to the WebSocket, with the array
/// it carries. The session's push-time check re-authorizes the read of
/// `array` before the bytes leave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArrayFrame {
    /// The bare array name the frame carries data of.
    pub array: String,
    /// The encoded `SyncFrame`.
    pub bytes: Vec<u8>,
}

impl ArrayFrame {
    pub fn new(array: impl Into<String>, bytes: Vec<u8>) -> Self {
        Self {
            array: array.into(),
            bytes,
        }
    }
}

/// Registry of connected Lite sessions for outbound array frame delivery.
///
/// Thread-safe: `register` / `unregister` from the sync listener task;
/// `enqueue` from `ArrayFanout` after an op is applied.
struct SessionDelivery {
    sender: mpsc::Sender<ArrayFrame>,
    /// The arrays whose frames the full channel refused. While it holds any,
    /// every frame is refused, so no cursor moves past a refused frame. The
    /// session releases an array once it ran that array's catch-up.
    lagged: LagSet,
}

pub struct ArrayDeliveryRegistry {
    sessions: RwLock<HashMap<String, SessionDelivery>>,
    channel_capacity: usize,
    /// Monotonic count of sessions registered since startup.
    pub sessions_registered: AtomicU64,
    /// Monotonic count of frames dropped due to back-pressure.
    pub frames_dropped: AtomicU64,
}

impl Default for ArrayDeliveryRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ArrayDeliveryRegistry {
    /// Construct an empty registry.
    pub fn new() -> Self {
        Self::with_capacity(CHANNEL_CAPACITY)
    }

    fn with_capacity(channel_capacity: usize) -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            channel_capacity,
            sessions_registered: AtomicU64::new(0),
            frames_dropped: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_test_capacity(channel_capacity: usize) -> Self {
        Self::with_capacity(channel_capacity)
    }

    /// Register a session and return the `Receiver` end of its delivery
    /// channel.  The sync listener drains this in its send loop.
    pub fn register(&self, session_id: String) -> mpsc::Receiver<ArrayFrame> {
        let (tx, rx) = mpsc::channel(self.channel_capacity);
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        sessions.insert(
            session_id.clone(),
            SessionDelivery {
                sender: tx,
                lagged: LagSet::default(),
            },
        );
        self.sessions_registered.fetch_add(1, Ordering::Relaxed);
        info!(session = %session_id, "array_delivery: session registered");
        rx
    }

    /// Unregister a disconnected session and drop its sender.
    pub fn unregister(&self, session_id: &str) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        if sessions.remove(session_id).is_some() {
            debug!(session = %session_id, "array_delivery: session unregistered");
        }
    }

    /// Enqueue a frame for delivery to `session_id`.
    ///
    /// Uses `try_send` so callers are never blocked. A full channel lags the
    /// session and records the frame's array. A lagged session refuses every
    /// later frame and records its array too, so no later enqueue moves a
    /// cursor past a refused frame. The session loop recovers each recorded
    /// array with a catch-up, then [`Self::release_lagged`] ends the lag.
    pub fn enqueue(&self, session_id: &str, frame: ArrayFrame) -> bool {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        let Some(session) = sessions.get_mut(session_id) else {
            return false;
        };
        if session.lagged.is_lagged() {
            session.lagged.note(&frame.array);
            self.frames_dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }

        match session.sender.try_send(frame) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(frame)) => {
                session.lagged.note(&frame.array);
                self.frames_dropped.fetch_add(1, Ordering::Relaxed);
                warn!(
                    session = %session_id,
                    array = %frame.array,
                    "array_delivery: channel full, session lagged until its catch-up runs"
                );
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                debug!(session = %session_id, "array_delivery: session channel closed (disconnected)");
                false
            }
        }
    }

    /// The arrays the session's channel refused frames of. `Clear` for an
    /// unknown session.
    pub fn lagged_arrays(&self, session_id: &str) -> LaggedArrays {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(session_id)
            .map_or(LaggedArrays::Clear, |session| session.lagged.snapshot())
    }

    /// Whether the session's channel refuses every frame.
    pub fn is_lagged(&self, session_id: &str) -> bool {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions
            .get(session_id)
            .is_some_and(|session| session.lagged.is_lagged())
    }

    /// Release the `recovered` arrays of a lagged session. The caller read
    /// each array's cursor while the session was lagged, so its catch-up
    /// covers every refused frame. The channel accepts frames again once no
    /// refused array is left.
    pub fn release_lagged(&self, session_id: &str, recovered: &[String]) {
        let mut sessions = self.sessions.write().unwrap_or_else(|p| p.into_inner());
        if let Some(session) = sessions.get_mut(session_id) {
            session.lagged.release(recovered);
        }
    }

    /// Number of currently registered sessions.
    pub fn active_sessions(&self) -> usize {
        let sessions = self.sessions.read().unwrap_or_else(|p| p.into_inner());
        sessions.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(bytes: Vec<u8>) -> ArrayFrame {
        ArrayFrame::new("arr", bytes)
    }

    #[tokio::test]
    async fn register_and_receive() {
        let reg = ArrayDeliveryRegistry::new();
        let mut rx = reg.register("s1".into());
        assert!(reg.enqueue("s1", frame(vec![1, 2, 3])));
        let received = rx.recv().await.expect("should receive frame");
        assert_eq!(received, frame(vec![1, 2, 3]));
    }

    #[tokio::test]
    async fn unregister_drops_sender() {
        let reg = ArrayDeliveryRegistry::new();
        let mut rx = reg.register("s1".into());
        reg.unregister("s1");
        // After unregister, the sender is dropped; channel is closed.
        assert!(!reg.enqueue("s1", frame(vec![9]))); // Session is gone.
        // rx.recv() returns None because sender was dropped on unregister.
        assert_eq!(rx.recv().await, None);
    }

    #[test]
    fn enqueue_unknown_session_fails() {
        let reg = ArrayDeliveryRegistry::new();
        assert!(!reg.enqueue("ghost", frame(vec![0])));
        assert_eq!(reg.frames_dropped.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_released_session_accepts_frames_again() {
        let reg = ArrayDeliveryRegistry::with_test_capacity(1);
        let mut rx = reg.register("s1".into());

        assert!(reg.enqueue("s1", frame(vec![1])));
        assert!(!reg.enqueue("s1", frame(vec![2])));
        assert!(reg.is_lagged("s1"));
        let LaggedArrays::Arrays(lagged) = reg.lagged_arrays("s1") else {
            panic!("the refused array is recorded");
        };
        assert_eq!(lagged, vec!["arr".to_string()]);
        assert_eq!(rx.recv().await, Some(frame(vec![1])));

        reg.release_lagged("s1", &lagged);
        assert!(!reg.is_lagged("s1"));
        assert!(reg.enqueue("s1", frame(vec![3])));
        assert_eq!(rx.recv().await, Some(frame(vec![3])));
    }

    #[test]
    fn a_frame_refused_while_lagged_records_its_array() {
        let reg = ArrayDeliveryRegistry::with_test_capacity(1);
        let _rx = reg.register("s1".into());
        assert!(reg.enqueue("s1", frame(vec![1])));
        assert!(!reg.enqueue("s1", frame(vec![2])));
        assert!(!reg.enqueue("s1", ArrayFrame::new("other", vec![3])));
        let LaggedArrays::Arrays(mut lagged) = reg.lagged_arrays("s1") else {
            panic!("the refused arrays are recorded");
        };
        lagged.sort();
        assert_eq!(lagged, vec!["arr".to_string(), "other".to_string()]);
    }

    #[tokio::test]
    async fn full_channel_lags_session_and_rejects_later_frames() {
        let reg = ArrayDeliveryRegistry::with_test_capacity(1);
        let mut rx = reg.register("s1".into());

        assert!(reg.enqueue("s1", frame(vec![1])));
        assert!(!reg.enqueue("s1", frame(vec![2])));
        assert_eq!(rx.recv().await, Some(frame(vec![1])));
        assert!(!reg.enqueue("s1", frame(vec![3])));
        assert!(rx.try_recv().is_err());

        reg.unregister("s1");
        let mut rx = reg.register("s1".into());
        assert!(reg.enqueue("s1", frame(vec![4])));
        assert_eq!(rx.recv().await, Some(frame(vec![4])));
    }
}
