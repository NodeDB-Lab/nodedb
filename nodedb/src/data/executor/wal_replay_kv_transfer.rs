// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the atomic KV `Transfer` / `TransferItem` delta records.
//!
//! `wal_dispatch_kv/encode.rs` logs these as DELTA records (inputs, not post-images)
//! because the Control Plane cannot know the post-transfer values before
//! dispatch. Replay re-executes the same pure computation
//! (`compute_transfer`) and the same mutation sequence the live handlers in
//! `handlers/kv/transfer.rs` perform, against whatever state this core's KV
//! engine holds at this point in LSN-ordered replay.

use nodedb_physical::physical_plan::{DeclaredColumn, TransferAmount};
use tracing::warn;

use super::core_loop::CoreLoop;
use super::handlers::kv::declared_body::fit_kv_image;
use super::handlers::kv::search_index::KvSearchTarget;
use super::handlers::kv::transfer_compute::{TransferError, compute_transfer};
use crate::data::executor::core_loop::write_note::KeyRepr;

/// Fields needed to replay one `kv_transfer` delta record.
pub(super) struct ReplayKvTransferParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub now_ms: u64,
    pub record_lsn: u64,
    pub collection: &'a str,
    pub source_key: &'a [u8],
    pub dest_key: &'a [u8],
    pub field: &'a str,
    pub amount: TransferAmount,
    pub debit_surrogate: u32,
    pub credit_surrogate: u32,
    /// The columns the live write re-typed both rows under.
    pub declared: &'a [DeclaredColumn],
}

/// Fields needed to replay one `kv_transfer_item` delta record.
pub(super) struct ReplayKvTransferItemParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub now_ms: u64,
    pub record_lsn: u64,
    pub source_collection: &'a str,
    pub dest_collection: &'a str,
    pub item_key: &'a [u8],
    pub dest_key: &'a [u8],
    pub surrogate: u32,
    /// The destination's columns the live move re-typed the row under.
    pub declared: &'a [DeclaredColumn],
}

impl CoreLoop {
    /// Replay a `kv_transfer` delta: re-read source/dest, re-run
    /// `compute_transfer`, re-write both keys. Returns the number of `put`s
    /// applied (0 if the record was skipped).
    ///
    /// A source key absent from this core's KV engine (e.g. the collection
    /// was truncated by a later, already-replayed record that this record
    /// predates and the tombstone gate didn't catch, or the WAL was
    /// truncated/corrupted between the originating `kv_put` and this
    /// record) makes the transfer unresolvable. Mirroring how the sibling
    /// `kv_field_set` arm above is skipped outright when its precondition
    /// (an existing value) cannot be met, this logs a `warn` with the
    /// collection/keys and skips the record rather than panicking or
    /// fabricating a balance.
    pub(super) fn replay_kv_transfer(&mut self, p: ReplayKvTransferParams<'_>) -> usize {
        let Some(source_bytes) = self.kv_engine.get(
            p.database_id,
            p.tenant_id,
            p.collection,
            p.source_key,
            p.now_ms,
        ) else {
            warn!(
                core = self.core_id,
                collection = p.collection,
                source_key = %String::from_utf8_lossy(p.source_key),
                dest_key = %String::from_utf8_lossy(p.dest_key),
                "WAL kv_transfer replay: source key missing, skipping record"
            );
            return 0;
        };

        let dest_live = self.kv_engine.get(
            p.database_id,
            p.tenant_id,
            p.collection,
            p.dest_key,
            p.now_ms,
        );
        // Each row keeps its own live expiry. A destination with no live row
        // gets none.
        let source_expiry =
            self.kv_engine
                .stored_expiry_ms(p.database_id, p.tenant_id, p.collection, p.source_key);
        let dest_expiry = dest_live.as_ref().map_or(0, |_| {
            self.kv_engine
                .stored_expiry_ms(p.database_id, p.tenant_id, p.collection, p.dest_key)
        });
        let dest_bytes = dest_live.unwrap_or_default();
        let dest_ref = if dest_bytes.is_empty() {
            None
        } else {
            Some(dest_bytes.as_slice())
        };

        let computed =
            match compute_transfer(&source_bytes, dest_ref, p.field, p.amount, p.declared) {
                Ok(c) => c,
                // The live write refused the same balance against the same
                // pre-state, so the record converges to the same no-op.
                Err(TransferError::Declared(error)) => {
                    warn!(
                        core = self.core_id,
                        collection = p.collection,
                        source_key = %String::from_utf8_lossy(p.source_key),
                        dest_key = %String::from_utf8_lossy(p.dest_key),
                        %error,
                        "WAL kv_transfer replay: declared column rule refused a balance, \
                         skipping record"
                    );
                    return 0;
                }
                Err(TransferError::TypeMismatch(detail)) => {
                    warn!(
                        core = self.core_id,
                        collection = p.collection,
                        source_key = %String::from_utf8_lossy(p.source_key),
                        dest_key = %String::from_utf8_lossy(p.dest_key),
                        %detail,
                        "WAL kv_transfer replay: type mismatch, skipping record"
                    );
                    return 0;
                }
                Err(TransferError::InsufficientBalance { have, need }) => {
                    warn!(
                        core = self.core_id,
                        collection = p.collection,
                        source_key = %String::from_utf8_lossy(p.source_key),
                        dest_key = %String::from_utf8_lossy(p.dest_key),
                        %have,
                        %need,
                        "WAL kv_transfer replay: insufficient balance, skipping record"
                    );
                    return 0;
                }
            };

        // Both rows are bound before either is written, so a replayed
        // transfer cannot half-apply.
        let writes = [
            (
                p.source_key,
                computed.new_source.as_slice(),
                p.debit_surrogate,
                source_expiry,
            ),
            (
                p.dest_key,
                computed.new_dest.as_slice(),
                p.credit_surrogate,
                dest_expiry,
            ),
        ];
        for (key, value, surrogate, _) in writes {
            let checked = crate::engine::kv::KvWriteRefusal::check(
                p.collection,
                key,
                value,
                nodedb_types::Surrogate::new(surrogate),
            );
            if let Err(e) = checked {
                self.replay_kv_write_refused("transfer", p.record_lsn, e);
                return 0;
            }
        }
        for (key, value, surrogate, expire_at_ms) in writes {
            let params = crate::engine::kv::KvPutParams {
                database_id: p.database_id,
                tenant_id: p.tenant_id,
                collection: p.collection,
                key,
                value,
                ttl_ms: 0,
                now_ms: p.now_ms,
                surrogate: nodedb_types::Surrogate::new(surrogate),
            };
            if let Err(e) = self
                .kv_engine
                .without_table_quota(|kv| kv.put_with_absolute_expiry(params, expire_at_ms))
            {
                self.replay_kv_write_refused("transfer", p.record_lsn, e);
                return 0;
            }
            self.sync_kv_key_search_replay(
                KvSearchTarget::new(p.database_id, p.tenant_id, p.collection),
                key,
                p.record_lsn,
            );
        }
        self.note_replay_write(
            p.database_id,
            p.tenant_id,
            p.collection,
            Some(KeyRepr::KvKey(Box::from(p.source_key))),
            p.record_lsn,
        );
        self.note_replay_write(
            p.database_id,
            p.tenant_id,
            p.collection,
            Some(KeyRepr::KvKey(Box::from(p.dest_key))),
            p.record_lsn,
        );
        2
    }

    /// Replay a `kv_transfer_item` delta: re-verify source ownership, then
    /// re-run the delete+insert pair. Returns `(puts, deletes)` applied.
    ///
    /// A missing source item (already moved, or its originating `kv_put`
    /// never reached this core) makes the move unresolvable — logs a `warn`
    /// and skips, matching the missing-source policy in
    /// [`Self::replay_kv_transfer`].
    pub(super) fn replay_kv_transfer_item(
        &mut self,
        p: ReplayKvTransferItemParams<'_>,
    ) -> (usize, usize) {
        let Some(item_data) = self.kv_engine.get(
            p.database_id,
            p.tenant_id,
            p.source_collection,
            p.item_key,
            p.now_ms,
        ) else {
            warn!(
                core = self.core_id,
                source_collection = p.source_collection,
                dest_collection = p.dest_collection,
                item_key = %String::from_utf8_lossy(p.item_key),
                "WAL kv_transfer_item replay: source item missing, skipping record"
            );
            return (0, 0);
        };
        // The moved row keeps the source row's absolute expiry.
        let expire_at_ms = self.kv_engine.stored_expiry_ms(
            p.database_id,
            p.tenant_id,
            p.source_collection,
            p.item_key,
        );
        // The row arriving at the destination meets the destination's
        // declared numeric columns. The live move refused a row they refuse,
        // so the record converges to the same no-op. The record holds the
        // columns the live move used.
        let dest_data = match fit_kv_image(&item_data, p.declared) {
            Ok(fitted) => fitted.unwrap_or(item_data),
            Err(error) => {
                warn!(
                    core = self.core_id,
                    source_collection = p.source_collection,
                    dest_collection = p.dest_collection,
                    item_key = %String::from_utf8_lossy(p.item_key),
                    %error,
                    "WAL kv_transfer_item replay: declared column rule refused the row, \
                     skipping record"
                );
                return (0, 0);
            }
        };

        // The moved row is bound and within the row limit before the source
        // row is deleted.
        let surrogate = nodedb_types::Surrogate::new(p.surrogate);
        if let Err(e) = crate::engine::kv::KvWriteRefusal::check(
            p.dest_collection,
            p.dest_key,
            &dest_data,
            surrogate,
        ) {
            self.replay_kv_write_refused("transfer_item", p.record_lsn, e);
            return (0, 0);
        }
        if let Err(e) =
            self.kv_engine
                .check_collection_identity(p.database_id, p.tenant_id, p.dest_collection)
        {
            self.replay_kv_write_refused("transfer_item", p.record_lsn, e.into());
            return (0, 0);
        }
        let src_target = KvSearchTarget::new(p.database_id, p.tenant_id, p.source_collection);
        let src_surrogate = self.kv_key_surrogate_for_search(src_target, p.item_key);
        let source_expiry = self.kv_engine.live_expiry_at(
            p.database_id,
            p.tenant_id,
            p.source_collection,
            p.item_key,
            p.now_ms,
        );
        let dest_expiry_rule = if source_expiry != crate::engine::kv::entry::NO_EXPIRY {
            crate::engine::kv::KvWriteExpiry::Absolute(source_expiry)
        } else {
            crate::engine::kv::KvWriteExpiry::Clear
        };
        self.kv_engine.delete(
            p.database_id,
            p.tenant_id,
            p.source_collection,
            &[p.item_key.to_vec()],
            p.now_ms,
        );
        if let Some(s) = src_surrogate {
            let sys_to = self.bitemporal_ordinal();
            self.remove_kv_row_search_replay(src_target, s, sys_to, p.record_lsn);
        }
        let params = crate::engine::kv::KvPutParams {
            database_id: p.database_id,
            tenant_id: p.tenant_id,
            collection: p.dest_collection,
            key: p.dest_key,
            value: &dest_data,
            ttl_ms: 0,
            now_ms: p.now_ms,
            surrogate,
        };
        if let Err(e) = self
            .kv_engine
            .without_table_quota(|kv| kv.put_with_absolute_expiry(params, expire_at_ms))
        {
            self.replay_kv_write_refused("transfer_item", p.record_lsn, e);
            return (0, 0);
        }
        self.sync_kv_key_search_replay(
            KvSearchTarget::new(p.database_id, p.tenant_id, p.dest_collection),
            p.dest_key,
            p.record_lsn,
        );

        self.note_replay_write(
            p.database_id,
            p.tenant_id,
            p.source_collection,
            Some(KeyRepr::KvKey(Box::from(p.item_key))),
            p.record_lsn,
        );
        self.note_replay_write(
            p.database_id,
            p.tenant_id,
            p.dest_collection,
            Some(KeyRepr::KvKey(Box::from(p.dest_key))),
            p.record_lsn,
        );

        (1, 1)
    }

    /// Decode + tombstone-gate + replay one `kv_transfer` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_transfer`
    /// discriminator shape (caller tries the next candidate arm), otherwise
    /// `Some(puts_applied)` (0 if tombstoned or skipped).
    pub(super) fn try_replay_kv_transfer(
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
            source_key,
            dest_key,
            field,
            amount,
            debit_surrogate,
            credit_surrogate,
            declared,
        ) = zerompk::from_msgpack::<(
            &str,
            String,
            Vec<u8>,
            Vec<u8>,
            String,
            TransferAmount,
            u32,
            u32,
            Vec<DeclaredColumn>,
        )>(payload)
        .ok()?;
        if disc != "kv_transfer" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
            return Some(0);
        }
        Some(self.replay_kv_transfer(ReplayKvTransferParams {
            database_id,
            tenant_id,
            now_ms,
            record_lsn,
            collection: &collection,
            source_key: &source_key,
            dest_key: &dest_key,
            field: &field,
            amount,
            debit_surrogate,
            credit_surrogate,
            declared: &declared,
        }))
    }

    /// Decode + skip-gate + replay one `kv_transfer_item` WAL record.
    ///
    /// Returns `None` when `payload` does not match the `kv_transfer_item`
    /// discriminator shape, otherwise `Some((puts, deletes))` applied (both
    /// 0 if skipped). The move touches two collections, so it is skipped whole
    /// if either side is gated out — matching the single-collection gate used
    /// for every other KV WAL arm, applied to both collections
    /// `execute_kv_transfer_item` authoritatively mutates (delete from source,
    /// insert into dest).
    ///
    /// Gating on either side is only sound because the two sides can never
    /// disagree. The tombstone half is per-collection, but the checkpoint half
    /// is engine-wide: a KV checkpoint publishes every collection at ONE LSN
    /// atomically, so this record is either below that LSN for both sides or
    /// above it for both. Were the checkpoint floor per-collection, a
    /// source-covered / dest-uncovered split would be unrepresentable here —
    /// skipping would drop the dest insert, applying would double-debit the
    /// source. See `kv_checkpoint.rs`.
    pub(super) fn try_replay_kv_transfer_item(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        now_ms: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> Option<(usize, usize)> {
        let (disc, source_collection, dest_collection, item_key, dest_key, surrogate, declared) =
            zerompk::from_msgpack::<(
                &str,
                String,
                String,
                Vec<u8>,
                Vec<u8>,
                u32,
                Vec<DeclaredColumn>,
            )>(payload)
            .ok()?;
        if disc != "kv_transfer_item" {
            return None;
        }
        let tombstones = &tombstones.for_database(database_id);
        if self.skip_kv_replay_record(tombstones, tenant_id, &source_collection, record_lsn)
            || self.skip_kv_replay_record(tombstones, tenant_id, &dest_collection, record_lsn)
        {
            return Some((0, 0));
        }
        Some(self.replay_kv_transfer_item(ReplayKvTransferItemParams {
            database_id,
            tenant_id,
            now_ms,
            record_lsn,
            source_collection: &source_collection,
            dest_collection: &dest_collection,
            item_key: &item_key,
            dest_key: &dest_key,
            surrogate,
            declared: &declared,
        }))
    }
}

#[cfg(test)]
#[path = "wal_replay_kv_transfer_tests.rs"]
mod tests;
