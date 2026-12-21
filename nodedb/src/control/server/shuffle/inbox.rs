// SPDX-License-Identifier: BUSL-1.1

//! Cross-node streaming-shuffle receiver registry + per-part file-backed
//! staging inbox (E3b).
//!
//! # Receive-to-spill (design D1)
//!
//! A cross-node shuffle join stages each side's rows to a LOCAL scratch file on
//! the consumer node, then runs the existing grace-hash join over those files
//! ([`crate::data::executor`]'s `execute_shuffle_join`). This module owns the
//! receive-to-spill half: as `ShufflePush` chunks arrive over QUIC, each is
//! exploded into its individual join rows and appended — one
//! `[u32 LE len][row-bytes]` frame per row — to a per-`(shuffle_id, part, side)`
//! staging file. That frame format is byte-identical to what the Data Plane's
//! `FrameStreamReader` (and `RowSource::ShuffleStream`) reads, so the staged
//! file feeds the grace join directly once the build barrier completes.
//!
//! # Plane discipline
//!
//! The inbox / registry are **Send + Sync** and live in the Control Plane's
//! `SharedState`. The staging WRITE path runs on the Tokio transport reactor, so
//! it uses [`tokio::fs`] and awaits each append — a synchronous `std::fs` write
//! would block the reactor thread, and the awaited write is also what lets QUIC
//! flow control back-pressure the producer. Memory stays bounded: exactly one
//! chunk array is decoded at a time. The staged FILE is later opened by the
//! `!Send` Data Plane through a different handle (`FrameStreamReader`), strictly
//! after [`ShuffleInbox::finalize`] has flushed + synced it.
//!
//! # Build barrier
//!
//! Each inbox tracks how many distinct producers (`producer_count`) are expected
//! to push to this `(shuffle_id, part, side)`. The side is complete only once an
//! `End` frame has been received from **all** of them — see
//! [`ShuffleInbox::record_end`] / [`ShuffleInbox::barrier_complete`]. The inbox
//! is flushed + synced to disk ([`ShuffleInbox::finalize`]) when the barrier
//! fires, making the staged file durable and complete for the reader.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use nodedb_cluster::TypedClusterError;
use tokio::io::AsyncWriteExt;

use super::frame_explode::explode_row_array;

/// Key for one shuffle receiver inbox: `(shuffle_id, part, side)`.
///
/// `side` is `0` for the build side and `1` for the probe side of a hash join.
pub type ShuffleKey = (u64, u32, u8);

/// A file-backed receiver inbox for one `(shuffle_id, part, side)`.
///
/// Arriving chunk payloads (each a standalone msgpack row array) are exploded
/// into individual rows and appended as `[u32 LE len][row-bytes]` frames to a
/// staging file. Also holds the per-part build-barrier state.
pub struct ShuffleInbox {
    /// Deterministic staging-file path for this part (under the registry's base
    /// dir). Lazily created on the first appended chunk.
    path: PathBuf,
    /// The append-mode staging-file handle, lazily opened on the first chunk and
    /// guarded so concurrent appends from the transport read-loop serialize.
    writer: tokio::sync::Mutex<Option<tokio::fs::File>>,
    /// Number of producers expected to push to this part. The barrier fires once
    /// `ends_received == producer_count`.
    producer_count: usize,
    /// Count of `End` frames received so far (one per finished producer).
    ends_received: AtomicUsize,
    /// First terminal error reported by any producer, if any.
    error: Mutex<Option<TypedClusterError>>,
    /// `true` once [`ShuffleInbox::finalize`] has successfully flushed + synced
    /// the staging file. The consumer waits on this before reading the staged
    /// file so it never opens a partially-written / unsynced file.
    finalized: AtomicBool,
    /// Wakes every task parked in [`ShuffleInbox::wait_finalized`] when
    /// `finalized` flips to `true`.
    finalized_notify: tokio::sync::Notify,
}

impl ShuffleInbox {
    /// Create an inbox that stages rows to `path`, expecting `producer_count`
    /// producers before the build barrier fires.
    ///
    /// `producer_count` is clamped to at least 1 so a zero never leaves the
    /// barrier permanently unfired.
    pub fn new(path: PathBuf, producer_count: usize) -> Self {
        Self {
            path,
            writer: tokio::sync::Mutex::new(None),
            producer_count: producer_count.max(1),
            ends_received: AtomicUsize::new(0),
            error: Mutex::new(None),
            finalized: AtomicBool::new(false),
            finalized_notify: tokio::sync::Notify::new(),
        }
    }

    /// Number of producers expected for this part.
    pub fn producer_count(&self) -> usize {
        self.producer_count
    }

    /// The deterministic staging-file path for this part.
    ///
    /// The Data Plane opens this through its own `FrameStreamReader` handle once
    /// [`ShuffleInbox::barrier_complete`] is true and [`ShuffleInbox::finalize`]
    /// has run.
    pub fn staged_path(&self) -> &Path {
        &self.path
    }

    /// Explode one chunk payload (a msgpack array of rows) into individual join
    /// rows and append a `[u32 LE len][row-bytes]` frame for each to the staging
    /// file.
    ///
    /// The file is lazily opened (creating parent dirs once) on the first chunk
    /// and reused for subsequent chunks. Appends serialize under the `writer`
    /// mutex; bounded memory — only this one chunk's row offsets are tracked at a
    /// time, and the awaited write back-pressures the producer through QUIC flow
    /// control. A malformed chunk array (bad header / truncated element) or any
    /// I/O failure is a hard error — never a silent drop.
    pub async fn append_chunk(&self, chunk_payload: &[u8]) -> crate::Result<()> {
        // Explode the chunk's msgpack row array into per-row byte slices using
        // the SAME reader the Data Plane's `decode_flat_row_array` uses
        // (`array_header` + `skip_value`), so the framing round-trips exactly
        // what `RowSource::ShuffleStream` reads.
        let frames = explode_row_array(chunk_payload)?;

        let mut guard = self.writer.lock().await;
        if guard.is_none() {
            *guard = Some(self.open_staging().await?);
        }
        let Some(file) = guard.as_mut() else {
            // Unreachable: just set above. Surface as a hard error rather than
            // unwrapping.
            return Err(crate::Error::Storage {
                engine: "shuffle-stage".into(),
                detail: format!(
                    "staging writer unexpectedly absent for {}",
                    self.path.display()
                ),
            });
        };

        for row in frames {
            let len = u32::try_from(row.len()).map_err(|_| crate::Error::Storage {
                engine: "shuffle-stage".into(),
                detail: format!(
                    "shuffle row exceeds u32 frame length ({} bytes) staging to {}",
                    row.len(),
                    self.path.display()
                ),
            })?;
            file.write_all(&len.to_le_bytes()).await?;
            file.write_all(row).await?;
        }
        Ok(())
    }

    /// Flush + sync the staging file so it is complete and durable for the Data
    /// Plane reader. Called when the build barrier completes.
    ///
    /// If no chunk was ever appended (zero rows were routed to this part/side),
    /// an EMPTY staging file is still created here so the Data-Plane grace reader
    /// opens a real (empty = zero-row) file rather than failing on a missing path.
    /// A finalized empty file is the affirmative "this side completed with zero
    /// rows" signal — distinct from a missing file, which would indicate the
    /// producer never ran.
    pub async fn finalize(&self) -> crate::Result<()> {
        let mut guard = self.writer.lock().await;
        if guard.is_none() {
            *guard = Some(self.open_staging().await?);
        }
        if let Some(file) = guard.as_mut() {
            file.flush().await?;
            file.sync_all().await?;
        }
        // Only AFTER a successful flush+sync (or the no-op empty-file case) do we
        // publish the finalized signal. Order matters: set the flag with Release
        // BEFORE waking waiters so a task that wakes and then re-checks
        // `is_finalized()` (Acquire) is guaranteed to observe `true`. A finalize
        // that errored above returns early and never marks finalized, so a waiter
        // stays parked and the consumer's deadline timeout fires instead of
        // racing a half-written file.
        self.finalized.store(true, Ordering::Release);
        self.finalized_notify.notify_waiters();
        Ok(())
    }

    /// `true` once [`ShuffleInbox::finalize`] has successfully completed.
    pub fn is_finalized(&self) -> bool {
        self.finalized.load(Ordering::Acquire)
    }

    /// Await `finalize()` completing on this inbox.
    ///
    /// Returns immediately if the inbox is already finalized. Otherwise parks
    /// until the next `finalize()` calls `notify_waiters()`.
    ///
    /// Race-freedom: the `Notify` future is created and `enable()`d (registering
    /// this waiter) BEFORE the `is_finalized()` flag is checked. If `finalize()`
    /// fires in the window between the flag-check and the registration in a naive
    /// implementation, the wakeup would be lost; enabling the notified future
    /// first closes that gap — any `notify_waiters()` after `enable()` is
    /// delivered to this future, and any `finalize()` before it is observed by
    /// the `is_finalized()` fast path.
    pub async fn wait_finalized(&self) {
        let notified = self.finalized_notify.notified();
        tokio::pin!(notified);
        // Register this waiter with the Notify BEFORE checking the flag.
        notified.as_mut().enable();
        if self.is_finalized() {
            return;
        }
        notified.await;
    }

    /// Open the staging file fresh (create + truncate), creating its parent
    /// directory tree once. Used lazily on the first appended chunk.
    ///
    /// Truncate — NOT append — is correct: the inbox opens the file ONCE and
    /// then writes every chunk's frames sequentially through this single held
    /// handle, so each `write_all` advances naturally. Truncating on open
    /// guarantees a stale file left at this deterministic path by a prior
    /// shuffle that reused the same `(shuffle_id, part, side)` (e.g. after a
    /// crash, or a reused id) is overwritten, not appended to — otherwise the
    /// reader would see the old rows concatenated with the new ones.
    async fn open_staging(&self) -> crate::Result<tokio::fs::File> {
        if let Some(parent) = self.path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| crate::Error::Storage {
                    engine: "shuffle-stage".into(),
                    detail: format!("create shuffle staging dir {}: {e}", parent.display()),
                })?;
        }
        tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "shuffle-stage".into(),
                detail: format!("open shuffle staging file {}: {e}", self.path.display()),
            })
    }

    /// Record one producer's `End` frame.
    ///
    /// Returns `true` when this `End` completes the barrier (i.e.
    /// `ends_received == producer_count`), meaning every expected producer has
    /// finished and this side is complete — the caller should then
    /// [`ShuffleInbox::finalize`] the staging file.
    pub fn record_end(&self) -> bool {
        let prev = self.ends_received.fetch_add(1, Ordering::AcqRel);
        prev + 1 >= self.producer_count
    }

    /// Number of `End` frames received so far.
    pub fn ends_received(&self) -> usize {
        self.ends_received.load(Ordering::Acquire)
    }

    /// `true` once an `End` has been received from every expected producer.
    pub fn barrier_complete(&self) -> bool {
        self.ends_received.load(Ordering::Acquire) >= self.producer_count
    }

    /// Capture a terminal error reported by a producer (first writer wins).
    pub fn set_error(&self, error: TypedClusterError) {
        let mut slot = self.error.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(error);
        }
    }

    /// Take the captured terminal error, if any, leaving `None` behind.
    pub fn take_error(&self) -> Option<TypedClusterError> {
        self.error.lock().unwrap_or_else(|p| p.into_inner()).take()
    }
}

/// Registry of [`ShuffleInbox`]es keyed by `(shuffle_id, part, side)`.
///
/// Owned by `SharedState` (`Send + Sync`). The transport read-loop creates and
/// feeds inboxes through the [`nodedb_cluster::ShuffleReceiver`] hook; the Data
/// Plane reads their staged files after the build barrier fires. Owns the base
/// staging directory under which every inbox's scratch file is laid out.
pub struct ShuffleReceiverRegistry {
    /// Root directory for all shuffle staging files (the node's data dir).
    base_dir: PathBuf,
    inboxes: Mutex<HashMap<ShuffleKey, Arc<ShuffleInbox>>>,
}

impl ShuffleReceiverRegistry {
    /// Create an empty registry whose inboxes stage under `base_dir`.
    pub fn new(base_dir: PathBuf) -> Self {
        Self {
            base_dir,
            inboxes: Mutex::new(HashMap::new()),
        }
    }

    /// Directory holding all staging files for `shuffle_id`:
    /// `base_dir/shuffle-stage/{shuffle_id}`.
    fn shuffle_dir(&self, shuffle_id: u64) -> PathBuf {
        self.base_dir
            .join("shuffle-stage")
            .join(shuffle_id.to_string())
    }

    /// Deterministic staging path for one part:
    /// `base_dir/shuffle-stage/{shuffle_id}/{part}-{side}.frames`.
    fn staged_path(&self, shuffle_id: u64, part: u32, side: u8) -> PathBuf {
        self.shuffle_dir(shuffle_id)
            .join(format!("{part}-{side}.frames"))
    }

    /// Get the inbox for `(shuffle_id, part, side)`, lazily creating it on the
    /// first frame with the carried `producer_count` and a deterministic staging
    /// path.
    ///
    /// Idempotent: subsequent frames for the same key reuse the existing inbox
    /// (the `producer_count` of the first creator wins).
    pub fn get_or_create(
        &self,
        shuffle_id: u64,
        part: u32,
        side: u8,
        producer_count: usize,
    ) -> Arc<ShuffleInbox> {
        let key = (shuffle_id, part, side);
        let mut map = self.inboxes.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(existing) = map.get(&key) {
            return Arc::clone(existing);
        }
        let path = self.staged_path(shuffle_id, part, side);
        let inbox = Arc::new(ShuffleInbox::new(path, producer_count));
        map.insert(key, Arc::clone(&inbox));
        inbox
    }

    /// Look up an existing inbox without creating one.
    pub fn get(&self, key: ShuffleKey) -> Option<Arc<ShuffleInbox>> {
        self.inboxes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&key)
            .map(Arc::clone)
    }

    /// Remove every inbox belonging to `shuffle_id` (all parts and sides) and
    /// best-effort delete its on-disk staging directory to release scratch.
    ///
    /// Called when a shuffle completes or is cancelled. A failed directory
    /// removal is logged and otherwise ignored — never a panic.
    pub fn unregister_shuffle(&self, shuffle_id: u64) {
        self.inboxes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(sid, _, _), _| *sid != shuffle_id);
        let dir = self.shuffle_dir(shuffle_id);
        if let Err(e) = std::fs::remove_dir_all(&dir)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(
                shuffle_id,
                dir = %dir.display(),
                error = %e,
                "failed to remove shuffle staging dir"
            );
        }
    }
}

#[cfg(test)]
#[path = "inbox_tests.rs"]
mod tests;
