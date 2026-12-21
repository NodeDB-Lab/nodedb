// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use tokio::sync::{mpsc, oneshot};

use crate::bridge::envelope::Response;
use crate::types::RequestId;

/// Per-request partial-response capacity. A streaming scan produces at most
/// `ceil(rows / STREAM_CHUNK_SIZE)` partials — a few hundred for the
/// largest realistic queries. Capacity here bounds how many chunks can
/// sit in RAM while the Control-Plane session's TCP write buffer is
/// stalled; once full, `complete` returns false so the Data Plane can
/// observe backpressure instead of silently growing RSS.
pub const REQUEST_CHANNEL_CAPACITY: usize = 256;

/// The sending ends of one tracked request.
struct PendingRequest {
    partials: mpsc::Sender<Response>,
    final_tx: oneshot::Sender<Response>,
}

type PendingMap = Mutex<HashMap<RequestId, PendingRequest>>;

/// The receiving end of one tracked request.
///
/// Partial responses arrive through a bounded channel. The final response
/// has a slot of its own, so a full partial channel never drops it.
///
/// Dropped before its final response, the receiver removes its tracker
/// entry: nobody reads the rest of that request's answer.
pub struct ResponseReceiver {
    partials: mpsc::Receiver<Response>,
    final_rx: Option<oneshot::Receiver<Response>>,
    /// The tracker entry this receiver reads. `None` for a receiver no
    /// tracker registered.
    entry: Option<(Weak<PendingMap>, RequestId)>,
}

impl Drop for ResponseReceiver {
    fn drop(&mut self) {
        if self.final_rx.is_none() {
            return;
        }
        if let Some((pending, request_id)) = &self.entry
            && let Some(pending) = pending.upgrade()
        {
            lock(&pending).remove(request_id);
        }
    }
}

fn lock(pending: &PendingMap) -> MutexGuard<'_, HashMap<RequestId, PendingRequest>> {
    match pending.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

impl ResponseReceiver {
    /// The next response: every buffered partial in order, then the final
    /// one. `None` once the final response was taken, or once the request
    /// ended without one.
    ///
    /// Cancel-safe: a dropped `recv` future loses no response.
    pub async fn recv(&mut self) -> Option<Response> {
        if let Some(response) = self.partials.recv().await {
            return Some(response);
        }
        let final_rx = self.final_rx.as_mut()?;
        let answer = final_rx.await;
        self.final_rx = None;
        answer.ok()
    }

    /// The next response when one is ready, without waiting. `None` when
    /// nothing is ready, or once the request ended.
    pub fn try_recv(&mut self) -> Option<Response> {
        match self.partials.try_recv() {
            Ok(response) => return Some(response),
            Err(mpsc::error::TryRecvError::Empty) => return None,
            Err(mpsc::error::TryRecvError::Disconnected) => {}
        }
        let final_rx = self.final_rx.as_mut()?;
        match final_rx.try_recv() {
            Ok(response) => {
                self.final_rx = None;
                Some(response)
            }
            Err(oneshot::error::TryRecvError::Empty) => None,
            Err(oneshot::error::TryRecvError::Closed) => {
                self.final_rx = None;
                None
            }
        }
    }

    /// A receiver fed by `partials` alone: every response, final included,
    /// arrives on it in order.
    #[cfg(test)]
    pub(crate) fn from_channel(partials: mpsc::Receiver<Response>) -> Self {
        Self {
            partials,
            final_rx: None,
            entry: None,
        }
    }
}

/// Routes Data Plane responses back to the waiting Control Plane session.
///
/// Each dispatched request registers its senders here. The background
/// response poller forwards responses as they arrive. For streaming queries,
/// multiple partial responses arrive before the final one.
///
/// - Partial responses (`response.partial == true`): forwarded but request
///   stays in the map for more chunks.
/// - Final response (`response.partial == false`): forwarded into the
///   request's final slot and request removed from the map.
#[derive(Default)]
pub struct RequestTracker {
    pending: Arc<PendingMap>,
}

impl RequestTracker {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock_pending(&self) -> MutexGuard<'_, HashMap<RequestId, PendingRequest>> {
        lock(&self.pending)
    }

    /// Register a pending request. Returns the receiver the session awaits.
    ///
    /// For non-streaming requests, exactly one response arrives.
    /// For streaming requests, multiple partial responses arrive before the final one.
    /// Partial capacity applies backpressure when the session is slow.
    pub fn register(&self, id: RequestId) -> ResponseReceiver {
        let (partials_tx, partials_rx) = mpsc::channel(REQUEST_CHANNEL_CAPACITY);
        let (final_tx, final_rx) = oneshot::channel();
        self.lock_pending().insert(
            id,
            PendingRequest {
                partials: partials_tx,
                final_tx,
            },
        );
        ResponseReceiver {
            partials: partials_rx,
            final_rx: Some(final_rx),
            entry: Some((Arc::downgrade(&self.pending), id)),
        }
    }

    /// Forward a response from the Data Plane to the waiting session.
    ///
    /// - If `response.partial` is true: sends the chunk but keeps the
    ///   request in the map for subsequent chunks.
    /// - If `response.partial` is false: puts the response in the final
    ///   slot and removes the request from the map. A full partial channel
    ///   never refuses it.
    ///
    /// Returns `false` if the request was cancelled or its receiver dropped,
    /// or if a partial found the session buffer full (backpressure signal —
    /// the Data Plane must stop producing further chunks for this request).
    pub fn complete(&self, response: Response) -> bool {
        let is_final = !response.partial;
        let mut pending = self.lock_pending();

        if is_final {
            match pending.remove(&response.request_id) {
                Some(request) => request.final_tx.send(response).is_ok(),
                None => false,
            }
        } else {
            let request_id = response.request_id;
            if let Some(request) = pending.get(&request_id) {
                match request.partials.try_send(response) {
                    Ok(()) => true,
                    Err(_) => {
                        // Full channel (session stalled) or closed (cancelled):
                        // evict the pending entry so the Data Plane stops
                        // producing further chunks for this request.
                        pending.remove(&request_id);
                        false
                    }
                }
            } else {
                false
            }
        }
    }

    /// Remove a pending request (e.g., on session disconnect).
    pub fn cancel(&self, id: &RequestId) {
        self.lock_pending().remove(id);
    }

    /// Number of in-flight requests.
    pub fn in_flight(&self) -> usize {
        self.lock_pending().len()
    }
}

#[cfg(test)]
#[path = "request_tracker_tests.rs"]
mod tests;
