// SPDX-License-Identifier: BUSL-1.1

//! What a raster load reserves from the memory governor, so the header caches
//! and block sets of all open loads share one bound.
//!
//! A load reserves the header bytes of each open round and keeps them, since
//! its readers hold what the rounds fetched. It reserves each block set before
//! fetching it and holds that until the rows of the set are fed.
//!
//! A load that cannot reserve a set first waits for its own sets to drain. The
//! refusal comes only when the set does not fit with none of them in flight.

use std::sync::Arc;

use nodedb_mem::{ReservationToken, ScopedMemory};
use nodedb_raster::{COALESCE_GAP, RasterReader, coalesce};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::blocks::BLOCK_QUEUE;
use super::error::DriveError;

/// Most block sets of one load alive at once: the queue, the set the producer
/// holds waiting for a queue slot, and the set the load feeds.
const SETS_IN_FLIGHT: u32 = BLOCK_QUEUE as u32 + 2;

/// A load's reservations for the header bytes of its open rounds.
pub struct OpenReservation {
    memory: ScopedMemory,
    /// One token per open round. The round limit bounds this list.
    tokens: Vec<ReservationToken>,
}

impl OpenReservation {
    pub fn new(memory: ScopedMemory) -> Self {
        Self {
            memory,
            tokens: Vec::new(),
        }
    }

    /// Reserve `bytes` of header ranges before the fetch.
    pub fn reserve(&mut self, bytes: u64) -> Result<(), DriveError> {
        let token = reserve(&self.memory, bytes)?;
        self.tokens.push(token);
        Ok(())
    }
}

/// Admits the block sets of one load.
#[derive(Clone)]
pub struct SetGate {
    memory: ScopedMemory,
    in_flight: Arc<Semaphore>,
}

/// What one block set holds until it drops.
pub struct SetReservation {
    _token: ReservationToken,
    _permit: OwnedSemaphorePermit,
}

impl SetGate {
    pub fn new(memory: ScopedMemory) -> Self {
        Self {
            memory,
            in_flight: Arc::new(Semaphore::new(SETS_IN_FLIGHT as usize)),
        }
    }

    /// Reserve `bytes` for one block set. The load's reader of the queue drains
    /// its own sets, so the wait here always ends.
    pub async fn admit(&self, bytes: u64) -> Result<SetReservation, DriveError> {
        let token = match reserve(&self.memory, bytes) {
            Ok(token) => token,
            Err(_) => {
                let drained = self
                    .in_flight
                    .acquire_many(SETS_IN_FLIGHT)
                    .await
                    .map_err(|e| DriveError::Task(e.to_string()))?;
                drop(drained);
                reserve(&self.memory, bytes)?
            }
        };
        let permit = Arc::clone(&self.in_flight)
            .acquire_owned()
            .await
            .map_err(|e| DriveError::Task(e.to_string()))?;
        Ok(SetReservation {
            _token: token,
            _permit: permit,
        })
    }
}

fn reserve(memory: &ScopedMemory, bytes: u64) -> Result<ReservationToken, DriveError> {
    let size = usize::try_from(bytes).unwrap_or(usize::MAX);
    memory.reserve(size).map_err(|refusal| DriveError::Memory {
        needed: bytes,
        refusal,
    })
}

/// The most bytes block `index` of every reader takes: the merged fetch and
/// its per-range copies, the decoded chunk and the split bands, and one mask
/// byte per pixel for each band and for the internal mask.
pub fn set_bytes<R: RasterReader>(readers: &[R], index: u32) -> Result<u64, DriveError> {
    let mut total = 0u64;
    for (source, reader) in readers.iter().enumerate() {
        let raster = |error| DriveError::Raster {
            index: source,
            error,
        };
        let ranges = reader.block_ranges(index).map_err(raster)?;
        let window = reader.block_window(index).map_err(raster)?;
        let copies: u64 = ranges.iter().map(|range| range.len()).sum();
        let merged: u64 = coalesce(ranges, COALESCE_GAP)
            .iter()
            .map(|range| range.len())
            .sum();
        let masks =
            (window.pixels() as u64).saturating_mul(reader.header().band_count() as u64 + 1);
        total = total
            .saturating_add(copies)
            .saturating_add(merged)
            .saturating_add(reader.block_bytes().saturating_mul(2))
            .saturating_add(masks);
    }
    Ok(total)
}

#[cfg(test)]
#[path = "memory_tests.rs"]
mod tests;
