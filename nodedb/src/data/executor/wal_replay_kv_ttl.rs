// SPDX-License-Identifier: BUSL-1.1

//! Regression coverage for the KV TTL / `expire_at_ms` drift fix.
//!
//! `KvOp::Put` / `Insert` / `InsertIfAbsent` / `InsertOnConflictUpdate` /
//! `BatchPut` resolve `now_ms` exactly once, in the Control Plane, at
//! WAL-append time (`wal_dispatch_kv::wal_append_kv_op`). That resolved
//! instant is encoded into the WAL record's trailing `expire_at_ms` element
//! AND threaded onto the dispatched `Request` (`resolved_now_ms`) so the live
//! Data-Plane apply installs the SAME instant. Replay installs the encoded
//! instant verbatim rather than recomputing `now_ms + ttl_ms` at replay time,
//! which would drift the expiry forward by the crash-to-restart delay. The KV
//! checkpoint stores the same resolved absolute instant for the rows below its
//! replay floor, and WAL replay recovers everything above it — an untested drift
//! on either path silently outlives its intended TTL after a crash-restart.

#[cfg(test)]
#[path = "wal_replay_kv_ttl_tests.rs"]
mod tests;
