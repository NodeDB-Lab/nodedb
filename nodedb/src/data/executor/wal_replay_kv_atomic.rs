// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the atomic KV `Cas` / `IncrFloat` / `GetSet` records.
//!
//! Unlike `kv_transfer` / `kv_transfer_item` (see `wal_replay_kv_transfer.rs`),
//! these three ops carry no precondition that can be unmet at replay time:
//! `cas` creates the key when `expected` is empty and the key is absent,
//! `incr_float` inits an absent key to `0.0`, and `getset` treats an absent
//! key as `old = None` and writes unconditionally. So replay is a direct call
//! into the live `KvEngine` method — the same one the autocommit dispatch
//! path calls — against whatever state this core's KV engine holds at this
//! point in LSN-ordered replay.
//!
//! `wal_append_if_write` appends the WAL record BEFORE dispatch, so a `Cas`
//! that failed its compare live (or an `IncrFloat` over a non-numeric value)
//! still has a durable record. Replay re-runs the same computation against
//! the same pre-state, fails identically, and mutates nothing — this
//! converges rather than diverges, so no success-gate is applied here.

use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape};
use tracing::warn;

use super::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::declared_body::fit_replayed_kv_image;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::engine::kv::{AtomicError, AtomicKeyCtx};

impl CoreLoop {
    /// Try each atomic KV delta-record shape (`kv_cas`, `kv_incr_float`,
    /// `kv_getset`) in turn against one WAL payload. Returns `None` only when
    /// none of the three discriminators match (caller tries the next
    /// candidate arm in `wal_replay/kv.rs`), otherwise `Some(puts)` from
    /// whichever arm decoded.
    pub(super) fn try_replay_kv_atomic(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        if let Some(applied) = self.try_replay_kv_cas(
            payload,
            tenant_id,
            database_id,
            now_ms,
            record_lsn,
            tombstones,
        ) {
            return Some(applied);
        }
        if let Some(applied) = self.try_replay_kv_incr_float(
            payload,
            tenant_id,
            database_id,
            now_ms,
            record_lsn,
            tombstones,
        ) {
            return Some(applied);
        }
        self.try_replay_kv_getset(
            payload,
            tenant_id,
            database_id,
            now_ms,
            record_lsn,
            tombstones,
        )
    }

    /// Decode + tombstone-gate + replay one `kv_cas` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_cas` discriminator
    /// shape (caller tries the next candidate arm), otherwise `Some(puts)` —
    /// `1` if the compare matched and the swap was applied, `0` if tombstoned
    /// or the compare failed (a correctly-converging no-op, not a skip).
    fn try_replay_kv_cas(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, expected, new_value, surrogate, declared) =
            zerompk::from_msgpack::<(
                &str,
                String,
                Vec<u8>,
                Vec<u8>,
                Vec<u8>,
                u32,
                Vec<DeclaredColumn>,
            )>(payload)
            .ok()?;
        if disc != "kv_cas" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        // Replay re-applies a write the policy already admitted when it was
        // first accepted. The declared column rule is part of the computation:
        // it runs under the columns the live write used, which the record holds.
        let gate = |image: &[u8]| fit_replayed_kv_image(image, &declared);
        let pk_column = self
            .kv_row_shape_of(database_id, tenant_id, &collection)
            .declared_pk;
        let result = self.kv_engine.without_table_quota(|kv| {
            kv.cas(
                AtomicKeyCtx {
                    database_id,
                    tenant_id,
                    collection: &collection,
                    key: &key,
                    now_ms,
                    surrogate: nodedb_types::Surrogate::new(surrogate),
                },
                &expected,
                &new_value,
                &gate,
                pk_column.as_deref(),
            )
        });
        let swapped = match result {
            Ok(result) => result.success(),
            Err(error) => {
                self.replay_swap_error("cas", &collection, &key, record_lsn, error);
                false
            }
        };
        if swapped {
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
        Some(usize::from(swapped))
    }

    /// Decode + tombstone-gate + replay one `kv_incr_float` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_incr_float`
    /// discriminator shape, otherwise `Some(puts)` — `1` if the increment
    /// applied, `0` if tombstoned or the current value was not numeric (a
    /// type-mismatch replays to the same no-op the live dispatch produced).
    fn try_replay_kv_incr_float(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, delta, surrogate, shape, declared) = zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            String,
            u32,
            KvCounterShape,
            Vec<DeclaredColumn>,
        )>(payload)
        .ok()?;
        if disc != "kv_incr_float" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        // Replay re-applies a write the policy already admitted when it was
        // first accepted; re-deciding it here would make recovery depend on
        // the policies of whoever happens to be connected. The declared column
        // rule is part of the computation, so it runs again under the
        // record's columns.
        let gate = |image: &[u8]| fit_replayed_kv_image(image, &declared);
        let pk_column = self
            .kv_row_shape_of(database_id, tenant_id, &collection)
            .declared_pk;
        match self.kv_engine.without_table_quota(|kv| {
            kv.incr_float(
                AtomicKeyCtx {
                    database_id,
                    tenant_id,
                    collection: &collection,
                    key: &key,
                    now_ms,
                    surrogate: nodedb_types::Surrogate::new(surrogate),
                },
                &delta,
                &shape,
                &gate,
                pk_column.as_deref(),
            )
        }) {
            Ok(_) => {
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
                Some(1)
            }
            Err(AtomicError::TypeMismatch { detail }) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(&key),
                    %detail,
                    "WAL kv_incr_float replay: type mismatch, skipping record"
                );
                Some(0)
            }
            Err(AtomicError::Counter(fault)) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(&key),
                    fault = fault.message(),
                    "WAL kv_incr_float replay: no value computed, skipping record"
                );
                Some(0)
            }
            Err(AtomicError::Encode { detail }) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(&key),
                    %detail,
                    "WAL kv_incr_float replay: re-encode failed, skipping record"
                );
                Some(0)
            }
            // The live write refused the same value against the same
            // pre-state, so the record converges to the same no-op.
            Err(AtomicError::Declared(error)) => {
                warn!(
                    core = self.core_id,
                    collection = %collection,
                    key = %String::from_utf8_lossy(&key),
                    %error,
                    "WAL kv_incr_float replay: declared column rule refused the value, \
                     skipping record"
                );
                Some(0)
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
                    "incr_float_admission",
                    record_lsn,
                    &format!(
                        "the RLS write gate refused a committed float increment on \
                         '{collection}': {error}"
                    ),
                );
                Some(0)
            }
            // The record carries no bound surrogate, so the row cannot be
            // installed under an identity.
            Err(AtomicError::Unbound(error)) => {
                self.replay_record_unapplied(
                    "kv",
                    "incr_float_identity",
                    record_lsn,
                    &error.to_string(),
                );
                Some(0)
            }
            // Refused the same way on every replica (`replay_policy`).
            Err(AtomicError::RowTooLarge(error)) => {
                self.replay_kv_row_too_large("incr_float", record_lsn, error);
                Some(0)
            }
            // Table-key hash collision across tenants/databases/collections.
            Err(AtomicError::Identity(error)) => {
                self.replay_record_unapplied(
                    "kv",
                    "incr_float_identity",
                    record_lsn,
                    &error.to_string(),
                );
                Some(0)
            }
            Err(AtomicError::MemoryQuotaExceeded(error)) => {
                self.replay_record_unapplied(
                    "kv",
                    "incr_float_quota",
                    record_lsn,
                    &error.to_string(),
                );
                Some(0)
            }
        }
    }

    /// Decode + tombstone-gate + replay one `kv_getset` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_getset`
    /// discriminator shape, otherwise `Some(1)` (or `Some(0)` if tombstoned).
    /// `getset` writes unconditionally regardless of whether the key existed.
    fn try_replay_kv_getset(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<usize> {
        let (disc, collection, key, new_value, surrogate, declared) =
            zerompk::from_msgpack::<(&str, String, Vec<u8>, Vec<u8>, u32, Vec<DeclaredColumn>)>(
                payload,
            )
            .ok()?;
        if disc != "kv_getset" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        // Replay re-applies a write the policy already admitted when it was
        // first accepted. The declared column rule is part of the computation,
        // under the record's columns.
        let gate = |image: &[u8]| fit_replayed_kv_image(image, &declared);
        let pk_column = self
            .kv_row_shape_of(database_id, tenant_id, &collection)
            .declared_pk;
        let result = self.kv_engine.without_table_quota(|kv| {
            kv.getset(
                AtomicKeyCtx {
                    database_id,
                    tenant_id,
                    collection: &collection,
                    key: &key,
                    now_ms,
                    surrogate: nodedb_types::Surrogate::new(surrogate),
                },
                &new_value,
                &gate,
                pk_column.as_deref(),
            )
        });
        if let Err(error) = result {
            self.replay_swap_error("getset", &collection, &key, record_lsn, error);
            return Some(0);
        }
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
        Some(1)
    }

    /// Handle a `cas` or `getset` record whose replay computed no value.
    ///
    /// The live apply of the same record against the same pre-state failed
    /// the same way and wrote nothing, so replay skips it. That covers a
    /// declared column rule refusal too. A refusal by the write policy cannot
    /// happen here: the replay gate decides no policy. Reaching it means a
    /// redo path re-decides writes that were already admitted, so replay
    /// halts and files a forensic report.
    fn replay_swap_error(
        &mut self,
        op: &'static str,
        collection: &str,
        key: &[u8],
        record_lsn: u64,
        error: AtomicError,
    ) {
        let detail = match error {
            AtomicError::TypeMismatch { detail } | AtomicError::Encode { detail } => detail,
            AtomicError::Counter(fault) => fault.message().to_string(),
            AtomicError::Declared(error) => error.to_string(),
            AtomicError::RowTooLarge(error) => {
                self.replay_kv_row_too_large(op, record_lsn, error);
                return;
            }
            AtomicError::Rejected(error) => {
                self.replay_record_unapplied(
                    "kv",
                    "swap_admission",
                    record_lsn,
                    &format!(
                        "the RLS write gate refused a committed {op} on '{collection}': {error}"
                    ),
                );
                return;
            }
            AtomicError::Unbound(error) => {
                self.replay_record_unapplied("kv", "swap_identity", record_lsn, &error.to_string());
                return;
            }
            AtomicError::Identity(error) => {
                self.replay_record_unapplied("kv", "swap_identity", record_lsn, &error.to_string());
                return;
            }
            AtomicError::MemoryQuotaExceeded(error) => {
                self.replay_record_unapplied("kv", "swap_quota", record_lsn, &error.to_string());
                return;
            }
        };
        warn!(
            core = self.core_id,
            collection = %collection,
            key = %String::from_utf8_lossy(key),
            op,
            %detail,
            "WAL kv swap replay: no value computed, skipping record"
        );
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_atomic_tests.rs"]
mod tests;
