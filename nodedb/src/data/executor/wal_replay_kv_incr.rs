// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the KV `Incr` (integer increment) delta record.
//!
//! `wal_append_kv_op` appends the `kv_incr` record BEFORE dispatch, so an
//! `Incr` that failed live (type mismatch / overflow) still has a durable
//! record. Replay re-runs the same computation against whatever value is
//! present in this core's KV engine at this point in LSN-ordered replay — a
//! live-failed increment replays to the same no-op, converging rather than
//! diverging, so no success-gate is applied here (same rationale as
//! `kv_incr_float` in `wal_replay_kv_atomic.rs`).
//!
//! The record is `("kv_incr", collection, key, delta, ttl_ms, surrogate,
//! shape, expire_at_ms, declared, ttl_mode)`. `shape` is the row an absent
//! key becomes, so replay creates the same row the live write did.
//! `expire_at_ms` is `Some` only when the live write's `ttl_ms > 0`: replay
//! installs that instant verbatim via `KvEngine::incr_with_absolute_expiry`
//! instead of recomputing `now_ms + ttl_ms`, which would drift the expiry
//! forward by the crash-to-restart delay. `ttl_ms == 0` preserves the key's
//! existing TTL.
//!
//! A `KvTtlMode::OnCreate` record arms its TTL only when the key was new at
//! the live write's instant, `expire_at_ms - ttl_ms`. Replay decides "new"
//! at that instant, never at the replay clock. At the replay clock, a key
//! that expired after the write reads as new and takes a TTL and a value the
//! live write never stored.
//!
//! Like every KV put-family record, `kv_incr` carries the row's surrogate,
//! and replay binds the same one.

use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape, KvTtlMode};
use tracing::warn;

use super::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::declared_body::fit_replayed_kv_image;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::engine::kv::{AtomicError, AtomicKeyCtx, IncrStep, Incremented};

/// The decoded `kv_incr` record.
type KvIncrRecord<'a> = (
    &'a str,
    String,
    Vec<u8>,
    i64,
    u64,
    u32,
    KvCounterShape,
    Option<u64>,
    Vec<DeclaredColumn>,
    KvTtlMode,
);

/// The instant a replayed `kv_incr` record reads the stored key at. An
/// `OnCreate` record with a recorded expiry reads at the live write's own
/// instant, `expire_at_ms - ttl_ms`. Every other record reads at
/// `replay_now_ms`.
fn incr_replay_read_ms(
    ttl_mode: KvTtlMode,
    ttl_ms: u64,
    expire_at_ms: Option<u64>,
    replay_now_ms: u64,
) -> u64 {
    match (ttl_mode, expire_at_ms) {
        (KvTtlMode::OnCreate, Some(expire_at_ms)) => expire_at_ms.saturating_sub(ttl_ms),
        _ => replay_now_ms,
    }
}

impl CoreLoop {
    /// Decode + tombstone-gate + replay one `kv_incr` WAL record.
    ///
    /// Returns `None` when `payload` is not a `kv_incr` record (caller tries
    /// the next candidate arm in `wal_replay/kv.rs`), otherwise `Some(puts)`:
    /// `1` if the increment applied, `0` if tombstoned or the live write
    /// computed no value (a type mismatch or overflow replays to the same
    /// no-op).
    pub(super) fn try_replay_kv_incr(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (
            disc,
            collection,
            key,
            delta,
            ttl_ms,
            surrogate,
            shape,
            expire_at_ms,
            declared,
            ttl_mode,
        ) = zerompk::from_msgpack::<KvIncrRecord<'_>>(payload).ok()?;
        if disc != "kv_incr" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        let ctx = AtomicKeyCtx {
            database_id,
            tenant_id,
            collection: &collection,
            key: &key,
            now_ms: incr_replay_read_ms(ttl_mode, ttl_ms, expire_at_ms, now_ms),
            surrogate: nodedb_types::Surrogate::new(surrogate),
        };
        // Replay re-applies a write the policy already admitted when it was
        // first accepted. Re-deciding it here would make recovery depend on
        // the policies of whoever happens to be connected. The declared
        // column rule is part of the computation, so it runs again under the
        // columns the live write used, which the record holds.
        let gate = |image: &[u8]| fit_replayed_kv_image(image, &declared);
        let admit: crate::engine::kv::AtomicImageGate<'_> = &gate;
        let pk_column = self
            .kv_row_shape_of(database_id, tenant_id, &collection)
            .declared_pk;
        let step = IncrStep {
            delta,
            ttl_ms,
            ttl_mode,
            shape: &shape,
        };
        let result = self.kv_engine.without_table_quota(|kv| match expire_at_ms {
            Some(expire_at_ms) => {
                kv.incr_with_absolute_expiry(ctx, step, expire_at_ms, admit, pk_column.as_deref())
            }
            None => kv.incr_step(ctx, step, admit, pk_column.as_deref()),
        });
        let applied = self.log_kv_incr_result(&collection, &key, delta, record_lsn, result);
        if applied > 0 {
            self.sync_kv_key_search_replay(
                KvSearchTarget::new(database_id, tenant_id, &collection),
                &key,
                record_lsn,
            );
            self.note_replay_write(
                database_id,
                tenant_id,
                &collection,
                Some(KeyRepr::KvKey(Box::from(key.as_slice()))),
                record_lsn,
            );
        }
        Some(applied)
    }

    /// Shared result handling for a `kv_incr` replay: `Ok` counts as one
    /// applied put; `TypeMismatch` / `Counter` / `Encode` / `Declared` are
    /// correctly-converging no-ops (the live dispatch would have failed
    /// identically), logged and skipped rather than treated as errors.
    ///
    /// `Rejected` is not one of those: it is a committed record this build
    /// declined to apply, so it halts recovery rather than converging — see
    /// its arm.
    fn log_kv_incr_result(
        &mut self,
        collection: &str,
        key: &[u8],
        delta: i64,
        record_lsn: u64,
        result: Result<Incremented<i64>, AtomicError>,
    ) -> usize {
        match result {
            Ok(_) => 1,
            Err(AtomicError::TypeMismatch { detail }) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(key),
                    delta,
                    %detail,
                    "WAL kv_incr replay: type mismatch, skipping record"
                );
                0
            }
            Err(AtomicError::Counter(fault)) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(key),
                    delta,
                    fault = fault.message(),
                    "WAL kv_incr replay: no value computed, skipping record"
                );
                0
            }
            Err(AtomicError::Encode { detail }) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(key),
                    delta,
                    %detail,
                    "WAL kv_incr replay: re-encode failed, skipping record"
                );
                0
            }
            // The live write refused the same value against the same
            // pre-state, so the record converges to the same no-op.
            Err(AtomicError::Declared(error)) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(key),
                    delta,
                    %error,
                    "WAL kv_incr replay: declared column rule refused the value, skipping record"
                );
                0
            }
            // Unreachable by construction: the replay gate decides no write
            // policy, so there is no predicate here that could refuse an
            // image. Reaching this arm means a redo path acquired a real
            // write policy, and recovery would then be re-deciding writes that
            // were already admitted when they were accepted — against
            // whichever identity happens to be connected at restart. Every
            // record it disagreed with would be dropped, leaving a hole in the
            // replayed suffix that no later read can tell apart from data
            // never written. So it takes the same halt every other unapplyable
            // committed record takes, which files a forensic report first.
            Err(AtomicError::Rejected(error)) => {
                self.replay_record_unapplied(
                    "kv",
                    "incr_admission",
                    record_lsn,
                    &format!(
                        "the RLS write gate refused a committed increment on \
                         '{collection}': {error}"
                    ),
                );
                0
            }
            // The record carries no bound surrogate, so the row cannot be
            // installed under an identity.
            Err(AtomicError::Unbound(error)) => {
                self.replay_record_unapplied("kv", "incr_identity", record_lsn, &error.to_string());
                0
            }
            // Refused the same way on every replica (`replay_policy`).
            Err(AtomicError::RowTooLarge(error)) => {
                self.replay_kv_row_too_large("incr", record_lsn, error);
                0
            }
            // Table-key hash collision across tenants/databases/collections.
            Err(AtomicError::Identity(error)) => {
                self.replay_record_unapplied("kv", "incr_identity", record_lsn, &error.to_string());
                0
            }
            Err(AtomicError::MemoryQuotaExceeded(error)) => {
                self.replay_record_unapplied("kv", "incr_quota", record_lsn, &error.to_string());
                0
            }
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_incr_tests.rs"]
mod tests;
