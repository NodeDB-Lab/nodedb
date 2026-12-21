// SPDX-License-Identifier: BUSL-1.1

//! The one process-wide allocator of client connection ids.
//!
//! pgwire, native and WebSocket RPC connections take one id each. A plain
//! HTTP request takes one id of its own. One allocator keeps every id
//! distinct across protocols, so a request stream names one client.

use std::sync::atomic::{AtomicU64, Ordering};

use super::connection::ConnectionId;

/// Failure to allocate a non-wrapping connection identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ConnectionAllocationError {
    #[error("connection identifier space exhausted")]
    Exhausted,
}

/// Allocator that never wraps into a previously issued id.
pub struct ConnectionIdAllocator {
    next: AtomicU64,
}

impl ConnectionIdAllocator {
    pub const fn new() -> Self {
        Self {
            next: AtomicU64::new(1),
        }
    }

    /// A fresh id, distinct from every id this allocator issued.
    pub fn allocate(&self) -> Result<ConnectionId, ConnectionAllocationError> {
        let id = self
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| ConnectionAllocationError::Exhausted)?;
        ConnectionId::new(id).map_err(|_| ConnectionAllocationError::Exhausted)
    }
}

impl Default for ConnectionIdAllocator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "connection_alloc_tests.rs"]
mod tests;
