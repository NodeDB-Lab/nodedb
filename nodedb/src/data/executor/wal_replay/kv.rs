// SPDX-License-Identifier: BUSL-1.1

//! KV WAL replay: rebuilds in-memory hash tables after crash.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::write_note::KeyRepr;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::wal_replay::kv_put::KvReplayRecord;
use crate::wal::redo::replay_origin::GroupedReplayOrigins;

impl CoreLoop {
    /// Whether a KV WAL record must not be re-applied: tombstoned, or below
    /// the checkpoint floor (most records are deltas, so re-applying one
    /// already folded in double-counts it). Floor is engine-wide, not
    /// per-collection — a checkpoint publishes all collections at one LSN.
    pub(in crate::data::executor) fn skip_kv_replay_record(
        &self,
        tombstones: &nodedb_wal::DatabaseTombstones<'_>,
        tenant_id: u64,
        collection: &str,
        record_lsn: u64,
    ) -> bool {
        tombstones.is_tombstoned(tenant_id, collection, record_lsn)
            || self.replay_watermark_skips(self.floors.replay_floors.kv.covers(record_lsn))
    }

    /// Replay WAL KV records to rebuild in-memory hash tables after crash.
    /// Records use generic `RecordType::Put`/`Delete` with a discriminator
    /// prefix in the payload. Called once at startup; each core replays
    /// only records routed to its vShard.
    pub fn replay_kv_wal(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let origins = GroupedReplayOrigins::default();
        self.replay_kv_wal_with_origins(records, num_cores, tombstones, &origins);
    }

    /// [`replay_kv_wal`](Self::replay_kv_wal) for a stream that merges
    /// committed sub-records: `grouped_origins` names the LSNs they carry.
    pub(crate) fn replay_kv_wal_with_origins(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
        grouped_origins: &GroupedReplayOrigins,
    ) {
        use nodedb_wal::record::RecordType;

        let mut puts = 0usize;
        let mut deletes = 0usize;

        let replay_now_ms = crate::engine::kv::current_ms();

        // Each record replays in its own KV apply scope, fixed at the
        // system-time ordinal the record carries: the one its live apply
        // stamped. Every sub-record of one redo or group record carries that
        // record's ordinal, so the whole record replays at one ordinal. A
        // record that carries none draws a fresh ordinal. Records replay in
        // LSN order, and a version below a key's newest stored version rises
        // above it, so every key's versions keep their order. The scope of a
        // record closes when the next record begins or the loop ends. Inside
        // a committed-redo install the install's scope is open and fixed, and
        // the record's scope joins it.
        let mut record_scope = None;
        for record in records {
            if let Some(scope) = record_scope.take() {
                self.kv_engine.close_write_scope(scope);
            }
            if self.replay_halted() {
                break;
            }
            let logical_type = record.logical_record_type();
            let record_type = RecordType::from_raw(logical_type);
            let is_put = record_type == Some(RecordType::Put);
            let is_delete = record_type == Some(RecordType::Delete);
            if !is_put && !is_delete {
                continue;
            }

            // Route to the correct core by vShard.
            let vshard_id = record.header.vshard_id as usize;
            let target_core = if num_cores > 0 {
                vshard_id % num_cores
            } else {
                0
            };
            if target_core != self.core_id {
                continue;
            }

            let tenant_id = record.header.tenant_id;
            let database_id = record.header.database_id;
            let record_lsn = record.header.lsn;
            let tombstones = &tombstones.for_database(database_id);
            let now_ms = kv_replay_record_now_ms(record, replay_now_ms);

            crate::fail_point!(self.fail_scope, "replay::kv_mid_pass");
            record_scope = Some(self.kv_engine.open_write_scope(record.system_ordinal()));
            let stamped_ms = kv_record_stamped_ms(record);
            let now_ms = stamped_ms.unwrap_or(replay_now_ms);
            // A standalone record is appended before its apply, which can
            // refuse it. A TTL change in it is judged at the record's instant.
            // A committed record holds only accepted changes.
            let judged_ms = stamped_ms.filter(|_| {
                !self.applying_committed_redo() && !grouped_origins.contains(record_lsn)
            });

            if is_put {
                // Absolute-overwrite puts — see `kv_put.rs` for the record
                // shapes and why the surrogate travels in the record.
                let kv_record = KvReplayRecord {
                    payload: &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                };

                // A pinned record's value re-types under its pins.
                let put = self.under_replay_pins(record_lsn, Some(0), |core| {
                    core.try_replay_kv_put(&kv_record, tombstones)
                });
                if let Some(applied) = put {
                    puts += applied;
                    continue;
                }
                if let Some(applied) = self.try_replay_kv_rewrite(&kv_record, tombstones) {
                    puts += applied;
                    continue;
                }
                // kv_expire / kv_persist change only the expiry of the value
                // the key holds when the record applies — see
                // `wal_replay_kv_expiry.rs`. A committed redo record carries
                // them for a transaction's TTL-only writes.
                if let Some(applied) = self.try_replay_kv_expire(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                    judged_ms,
                ) {
                    puts += applied;
                    continue;
                }
                if let Some(applied) = self.try_replay_kv_persist(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                    judged_ms,
                ) {
                    puts += applied;
                    continue;
                }
                // A RESTORE's redo carries each restored key with every
                // version at its backed-up ordinal.
                if let Some(applied) = self.try_replay_kv_restore(&kv_record, tombstones) {
                    puts += applied;
                    continue;
                }
                // A committed redo record carries only absolute `kv_put`
                // post-images, TTL changes and restored keys. Every other shape is left
                // unclaimed, so the validate pass refuses the record before
                // any arm writes.
                if self.applying_committed_redo() {
                    continue;
                }

                // A replicated TTL reap: see `wal_replay_kv_reap.rs`.
                if let Some(applied) = self.try_replay_kv_reap(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                if let Some(applied) = self.try_replay_kv_batch_put(&kv_record, tombstones) {
                    puts += applied;
                    continue;
                }

                // kv_transfer (delta, not a post-image): re-executes
                // `compute_transfer` against current state in LSN order.
                if let Some(applied) = self.try_replay_kv_transfer(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_transfer_item: re-verifies source ownership and
                // re-executes the delete+insert pair.
                if let Some((item_puts, item_deletes)) = self.try_replay_kv_transfer_item(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += item_puts;
                    deletes += item_deletes;
                    continue;
                }

                // kv_cas / kv_incr_float / kv_getset (deltas): re-run the
                // same live computation against current state.
                if let Some(applied) = self.try_replay_kv_atomic(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_field_set (delta): re-runs the same field merge against
                // current state.
                if let Some(applied) = self.try_replay_kv_field_set(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_insert_on_conflict_update (delta): re-runs the same
                // `merge_kv_conflict_body` RMW merge against current state.
                if let Some(applied) = self.try_replay_kv_insert_on_conflict_update(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_register_index / kv_drop_index — see `wal_replay_kv_index.rs`.
                if let Some(applied) = self.try_replay_kv_index(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_register_sorted_index — see `wal_replay_kv_sorted_index.rs`.
                if let Some(applied) = self.try_replay_kv_register_sorted_index(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // kv_incr (delta): re-runs the same integer increment
                // against current state.
                if let Some(applied) = self.try_replay_kv_incr(
                    &record.payload,
                    tenant_id,
                    database_id,
                    now_ms,
                    record_lsn,
                    tombstones,
                ) {
                    puts += applied;
                    continue;
                }

                // A KV put-family record of no current shape: refused, never
                // replayed without its surrogate. Any other `Put` payload
                // belongs to another engine's replay pass.
                if let Some(discriminator) =
                    super::kv_put::kv_put_family_discriminator(&record.payload)
                {
                    self.replay_record_unapplied(
                        "kv",
                        "put_decode",
                        record_lsn,
                        &format!("{discriminator} payload matched none of its record shapes"),
                    );
                    continue;
                }
            }

            if is_delete {
                // kv_delete: ("kv_delete", collection, keys)
                if let Ok((disc, collection, keys)) =
                    zerompk::from_msgpack::<(&str, String, Vec<Vec<u8>>)>(&record.payload)
                    && disc == "kv_delete"
                {
                    if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
                        continue;
                    }
                    if self.claim_for_validation() {
                        continue;
                    }
                    if self.recording_redo_undo() {
                        let undo: Vec<UndoEntry> = keys
                            .iter()
                            .filter_map(|key| {
                                let prior = self.kv_engine.stored_image(
                                    database_id,
                                    tenant_id,
                                    &collection,
                                    key,
                                )?;
                                Some(UndoEntry::KvDelete {
                                    collection: collection.clone(),
                                    key: key.clone(),
                                    prior,
                                })
                            })
                            .collect();
                        self.record_redo_undo(undo);
                    }
                    let search_target = KvSearchTarget::new(database_id, tenant_id, &collection);
                    let search_surrogates: Vec<_> =
                        if self.kv_needs_search_index(database_id, tenant_id, &collection) {
                            keys.iter()
                                .filter_map(|key| {
                                    self.kv_key_surrogate_for_search(search_target, key)
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                    self.kv_engine
                        .delete(database_id, tenant_id, &collection, &keys, now_ms);
                    if !search_surrogates.is_empty() {
                        let sys_to = self.bitemporal_ordinal();
                        self.truncate_kv_search_replay(
                            search_target,
                            &search_surrogates,
                            sys_to,
                            record_lsn,
                        );
                    }
                    for deleted_key in &keys {
                        self.note_replay_write(
                            database_id,
                            tenant_id,
                            &collection,
                            Some(KeyRepr::KvKey(Box::from(deleted_key.as_slice()))),
                            record_lsn,
                        );
                    }
                    deletes += keys.len();
                    continue;
                }

                // kv_truncate: ("kv_truncate", collection)
                if let Ok((disc, collection)) =
                    zerompk::from_msgpack::<(&str, String)>(&record.payload)
                    && disc == "kv_truncate"
                {
                    if self.skip_kv_replay_record(tombstones, tenant_id, &collection, record_lsn) {
                        continue;
                    }
                    if self.claim_for_validation() {
                        continue;
                    }
                    if self.recording_redo_undo() {
                        let rows =
                            self.kv_engine
                                .export_collection(database_id, tenant_id, &collection);
                        self.record_redo_undo([UndoEntry::KvTruncate {
                            collection: collection.clone(),
                            rows,
                        }]);
                    }
                    let search_target = KvSearchTarget::new(database_id, tenant_id, &collection);
                    let search_surrogates = self.kv_collection_surrogates_for_search(search_target);
                    self.kv_engine.truncate(database_id, tenant_id, &collection);
                    if !search_surrogates.is_empty() {
                        let sys_to = self.bitemporal_ordinal();
                        self.truncate_kv_search_replay(
                            search_target,
                            &search_surrogates,
                            sys_to,
                            record_lsn,
                        );
                    }
                    self.note_replay_wipe(database_id, tenant_id, &collection, record_lsn);
                    deletes += 1;
                    continue;
                }
                if self.applying_committed_redo() {
                    continue;
                }

                // No tombstone gate: the record carries only `index_name`,
                // no collection to gate on.
                if let Some(applied) =
                    self.try_replay_kv_drop_sorted_index(&record.payload, tenant_id, database_id)
                {
                    deletes += applied;
                }
            }
        }
        if let Some(scope) = record_scope.take() {
            self.kv_engine.close_write_scope(scope);
        }

        if puts > 0 || deletes > 0 {
            tracing::info!(
                core = self.core_id,
                puts,
                deletes,
                collections = self.kv_engine.stats().collection_count,
                "WAL KV replay complete"
            );
        }
    }
}

/// The wall-clock millisecond a KV WAL record's write ran at.
///
/// Production writes stamp `record.header.system_ordinal` before WAL append
/// (and replicate it across Raft). Judging expiry at that instant during
/// replay ensures a TTL that ended between the write and recovery does not
/// hide a row that was live when a delta record (`kv_transfer`,
/// `kv_transfer_item`, `kv_field_set`, `kv_insert_on_conflict_update`,
/// `kv_cas`, `kv_incr_float`, `kv_getset`, `kv_incr`) originally ran.
/// Records without a `system_ordinal` fall back to `replay_now_ms`.
fn kv_replay_record_now_ms(record: &nodedb_wal::WalRecord, replay_now_ms: u64) -> u64 {
    kv_record_stamped_ms(record).unwrap_or(replay_now_ms)
}

/// The instant `record.system_ordinal()` names, in ms. `None` for a record
/// that carries no ordinal.
fn kv_record_stamped_ms(record: &nodedb_wal::WalRecord) -> Option<u64> {
    record
        .system_ordinal()
        .and_then(|ordinal| u64::try_from(nodedb_types::ordinal_to_ms(ordinal)).ok())
}
