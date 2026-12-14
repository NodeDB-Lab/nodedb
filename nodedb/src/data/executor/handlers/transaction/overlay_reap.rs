// SPDX-License-Identifier: BUSL-1.1

//! Deterministic lease GC for per-transaction staging overlays.
//!
//! Each in-flight transaction stages its not-yet-durable writes into four
//! per-`TxnId` maps on `CoreLoop` (`txn_overlays`, `graph_txn_overlays`,
//! `array_txn_overlays`, `txn_created_columnar_engines`). They are normally released by
//! `MetaOp::DropTxnOverlay`, emitted by COMMIT/ROLLBACK. The teardown hooks
//! (pgwire `on_connection_end` → reclaim, native `run()` reclaim) drop the
//! overlay best-effort — they log and continue if the dispatch fails. This
//! module is the backstop for the residue: overlays orphaned when a client
//! vanishes, a teardown dispatch fails, or a vShard leader moves mid-txn.
//!
//! Every staged write and every in-transaction read-your-own-write refreshes
//! the overlay's `last_touch` stamp (see `TxnOverlay::touch`), so a still-live
//! transaction — even a long read-only one — always carries a fresh stamp.
//! [`CoreLoop::reap_expired_overlays`] reclaims only overlays whose stamp has
//! aged past [`OVERLAY_LEASE_NS`]. It runs synchronously from the maintenance
//! tick, between reactor tasks — never interleaved with a COMMIT's
//! `MetaOp::ResolveTxnPart` (which reads the overlay to build the redo),
//! because the core is single-threaded per shard.

use std::collections::HashSet;
use std::sync::atomic::Ordering;

use super::overlay_gauge::txn_spill_dir;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_dir};
use crate::types::TxnId;

/// Conservative logical-nanosecond lease after which an untouched per-txn
/// staging overlay is treated as abandoned and reclaimed.
///
/// INVARIANT: this MUST exceed the maximum legitimate live-idle window of an
/// open transaction. If it did not, a still-active txn's overlay could be
/// reaped while single-shard COMMIT (`MetaOp::ResolveTxnPart`) still needs to read
/// it to build the RedoRecord for vector/FTS index durability — corrupting a
/// live transaction. The governing bound is the session idle timeout (auth
/// config `idle_timeout_secs`, default 3600s = 1h; `session_absolute_timeout_secs`
/// caps total session life when set): a vanished client's connection is torn
/// down at that timeout, firing the best-effort overlay drop, and this reaper
/// only backstops the case where that teardown dispatch itself failed. Six
/// hours sits comfortably above the default 1h idle timeout with generous
/// margin. Biasing LONG is deliberate — a too-long lease only delays
/// reclaiming dead overlays, a too-short lease corrupts live ones.
///
/// Deriving this from the auth config (`>= 2 * max(idle_timeout, absolute_timeout)`)
/// is the follow-up once that config is threaded onto the Data-Plane core; it
/// is a Control-Plane `auth` config today and is not reachable from here.
pub(in crate::data::executor) const OVERLAY_LEASE_NS: i64 = 6 * 3_600 * 1_000_000_000;

/// Per-maintenance-tick cap on overlays reclaimed per call, mirroring the KV
/// expiry wheel's per-tick reap budget: a huge leak is drained across ticks so
/// a single maintenance pass never spikes reactor latency. The remainder is
/// reaped on subsequent ticks.
pub(in crate::data::executor) const OVERLAY_REAP_BUDGET: usize = 1_024;

impl CoreLoop {
    /// Refresh the lease stamp for `txn_id` on whichever of the three staging
    /// overlays currently hold it. Called from every in-transaction
    /// read-your-own-write path so a long read-only transaction never ages out
    /// (the load-bearing safety property of the reaper). A no-op for a txn with
    /// no overlay.
    pub(in crate::data::executor) fn touch_overlay(&self, txn_id: TxnId) {
        let ord = self.hlc.next_ordinal();
        if let Some(overlay) = self.txn_overlays.get(&txn_id) {
            overlay.touch(ord);
        }
        if let Some(overlay) = self.graph_txn_overlays.get(&txn_id) {
            overlay.touch(ord);
        }
        if let Some(overlay) = self.array_txn_overlays.get(&txn_id) {
            overlay.touch(ord);
        }
    }

    /// Release all staging state for `txn_id`: the value/TTL overlay, the
    /// parallel GRAPH and ARRAY overlays, their spill directory, its
    /// savepoint records, its resolve cursor, its timeseries resolve holds, and any
    /// still-empty columnar engines this transaction auto-created during
    /// staging. Decrements the
    /// `active_txn_overlays` gauge by the number of overlays removed and
    /// returns that count.
    ///
    /// Every in-memory release runs first. A spill directory that cannot be
    /// removed then files a faultbox report and returns the error.
    ///
    /// The single canonical teardown, shared by `MetaOp::DropTxnOverlay`
    /// (commit/rollback) and the lease reaper so the two can never drift. A
    /// txn-created columnar engine is dropped only when it has no memtable
    /// rows, no flushed segments, no PK bindings, no version chains, no delete
    /// bitmaps, and has never flushed (`next_segment_id() == 1`). A committed
    /// engine whose memtable flushed to segments survives teardown.
    pub(in crate::data::executor) fn drop_overlay_entry(
        &mut self,
        txn_id: TxnId,
    ) -> crate::Result<u64> {
        let removed = u64::from(self.txn_overlays.remove(&txn_id).is_some())
            + u64::from(self.graph_txn_overlays.remove(&txn_id).is_some())
            + u64::from(self.array_txn_overlays.remove(&txn_id).is_some());
        self.txn_savepoints.remove(&txn_id);
        // Cursors' and staged sources' spill files live in the txn spill dir removed below.
        self.resolve_cursors.close(txn_id);
        self.staged_sources.retain(|(t, _), _| *t != txn_id);
        self.classify_cursors.retain(|(t, _), _| *t != txn_id);
        if removed > 0
            && let Some(m) = &self.metrics
        {
            m.active_txn_overlays.fetch_sub(removed, Ordering::Relaxed);
        }
        self.ts_resolve_holds.retain(|_, holders| {
            holders.remove(&txn_id);
            !holders.is_empty()
        });
        if let Some(created) = self.txn_created_columnar_engines.remove(&txn_id) {
            for engine_key in created {
                let has_flushed = self
                    .columnar_flushed_segments
                    .get(&engine_key)
                    .is_some_and(|segments| !segments.is_empty());
                let still_empty = !has_flushed
                    && self
                        .columnar_engines
                        .get(&engine_key)
                        .is_some_and(|engine| {
                            engine.memtable().is_empty()
                                && engine.pk_index().is_empty()
                                && engine.version_chains().is_empty()
                                && engine.delete_bitmaps().is_empty()
                                && engine.next_segment_id() == 1
                        });
                if !still_empty {
                    continue;
                }
                // Another open transaction with staged rows here reads this
                // engine's schema. It takes over the cleanup.
                let heir = self
                    .txn_overlays
                    .iter()
                    .find(|(_, overlay)| overlay.stages_collection(&engine_key))
                    .map(|(id, _)| *id);
                match heir {
                    Some(heir) => {
                        self.txn_created_columnar_engines
                            .entry(heir)
                            .or_default()
                            .insert(engine_key);
                    }
                    None => {
                        self.columnar_engines.remove(&engine_key);
                        self.recharge_columnar_history(&engine_key);
                    }
                }
            }
        }
        remove_spill_dir(
            SpillKind::Txn,
            &txn_spill_dir(&self.data_dir, self.core_id, txn_id),
        )?;
        Ok(removed)
    }

    /// Reclaim per-txn staging overlays whose lease has expired.
    ///
    /// A txn survives when the MAX of its value-, graph-, and array-overlay
    /// stamps is at or above `peek() - OVERLAY_LEASE_NS` — a refresh on any
    /// overlay keeps the whole transaction alive. Capped at
    /// [`OVERLAY_REAP_BUDGET`] per call so a mass leak drains across ticks
    /// without stalling the reactor. Runs between tasks on the single-threaded
    /// core, so it never interleaves with a COMMIT resolve.
    pub(in crate::data::executor) fn reap_expired_overlays(&mut self) {
        let threshold = self.hlc.peek().saturating_sub(OVERLAY_LEASE_NS);

        // A transaction with no overlay on this core has no staged write to
        // rewind. Every write it stages later comes after all its savepoints,
        // so its correct rewind target is an empty journal. A missing record
        // gives exactly that, so its records go.
        let (value, graph, array) = (
            &self.txn_overlays,
            &self.graph_txn_overlays,
            &self.array_txn_overlays,
        );
        self.txn_savepoints.retain(|txn_id, _| {
            value.contains_key(txn_id) || graph.contains_key(txn_id) || array.contains_key(txn_id)
        });
        // A cursor of a transaction with an overlay closes with the overlay.
        // A cursor of one with none is released once it sits unread past
        // the lease. Its release counts against the tick's reap budget.
        let unread_cursors =
            self.resolve_cursors
                .expired(threshold, OVERLAY_REAP_BUDGET, |txn_id| {
                    value.contains_key(txn_id)
                        || graph.contains_key(txn_id)
                        || array.contains_key(txn_id)
                });

        // Union of txn ids across every overlay and any source-only / cursor-only stages.
        let candidates: HashSet<TxnId> = self
            .txn_overlays
            .keys()
            .chain(self.graph_txn_overlays.keys())
            .chain(self.array_txn_overlays.keys())
            .chain(self.staged_sources.keys().map(|(txn_id, _)| txn_id))
            .chain(self.classify_cursors.keys().map(|(txn_id, _)| txn_id))
            .copied()
            .collect();

        let mut expired: Vec<TxnId> = unread_cursors;
        for txn_id in candidates {
            if expired.len() >= OVERLAY_REAP_BUDGET {
                break;
            }
            let value_ord = self.txn_overlays.get(&txn_id).map(|o| o.last_touch());
            let graph_ord = self.graph_txn_overlays.get(&txn_id).map(|o| o.last_touch());
            let array_ord = self.array_txn_overlays.get(&txn_id).map(|o| o.last_touch());
            let staged_ord = self
                .staged_sources
                .iter()
                .filter(|((t, _), _)| *t == txn_id)
                .map(|(_, s)| s.last_touch())
                .max();
            let classify_ord = self
                .classify_cursors
                .iter()
                .filter(|((t, _), _)| *t == txn_id)
                .map(|(_, c)| c.last_touch())
                .max();
            let Some(max_ord) = value_ord
                .into_iter()
                .chain(graph_ord)
                .chain(array_ord)
                .chain(staged_ord)
                .chain(classify_ord)
                .max()
            else {
                continue;
            };
            if max_ord < threshold {
                expired.push(txn_id);
            }
        }

        if expired.is_empty() {
            return;
        }
        let reaped = expired.len();
        let mut cleanup_errors = 0usize;
        for txn_id in expired {
            // The release reports a spill directory it cannot remove at its
            // detection site. The reaper counts the failures and goes on: the
            // overlay itself is gone, and the next tick reaps the rest.
            if self.drop_overlay_entry(txn_id).is_err() {
                cleanup_errors += 1;
            }
        }
        if cleanup_errors > 0 {
            tracing::error!(
                core = self.core_id,
                cleanup_errors,
                "overlay lease GC: spill directories of reaped transactions were not removed"
            );
        }
        tracing::warn!(
            core = self.core_id,
            reaped,
            "overlay lease GC: reclaimed abandoned per-txn staging overlays past \
             lease (client vanished / teardown dispatch failed / leader moved \
             mid-txn)"
        );
    }
}

#[cfg(test)]
mod tests {
    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, PhysicalPlan};
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::types::TenantId;

    #[test]
    fn committed_flushed_txn_created_columnar_engine_survives_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        core.query_tuning.columnar_flush_threshold = 2;
        let task = make_default_task();
        let tid = task.request.tenant_id.as_u64();
        let collection = "flushed_txn_coll";
        let engine_key = (
            DatabaseId::DEFAULT,
            TenantId::new(tid),
            collection.to_string(),
        );

        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("valid schema");
        let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");

        let rows = vec![
            Value::Object(std::collections::HashMap::from([
                ("id".to_string(), Value::Integer(1)),
                ("v".to_string(), Value::Integer(10)),
            ])),
            Value::Object(std::collections::HashMap::from([
                ("id".to_string(), Value::Integer(2)),
                ("v".to_string(), Value::Integer(20)),
            ])),
        ];
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode payload");
        let plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            payload,
            format: "msgpack".into(),
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: Vec::new(),
            surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
            schema_bytes,
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        });

        let resp = core.commit_plans_for_test(&task, tid, &[plan], 55);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

        let engine = core
            .columnar_engines
            .get(&engine_key)
            .expect("flushed txn-created columnar engine must survive commit teardown");
        assert!(
            engine.memtable().is_empty(),
            "threshold flush drains the memtable before DropTxnOverlay runs"
        );
        assert!(
            core.columnar_flushed_segments
                .get(&engine_key)
                .is_some_and(|segs| !segs.is_empty()),
            "flushed segments must remain registered"
        );
        for (id, expected_v) in [(1i64, 10i64), (2, 20)] {
            let row = core
                .read_columnar_row_by_pk(&engine_key, &encode_pk(&Value::Integer(id)))
                .expect("read flushed row by PK")
                .expect("committed flushed row must remain readable");
            assert_eq!(row, vec![Value::Integer(id), Value::Integer(expected_v)]);
        }
    }
}
