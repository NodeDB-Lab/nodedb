// SPDX-License-Identifier: BUSL-1.1

//! Unified WAL-replay orchestration for a data-plane core on startup.
//!
//! Both the production data-plane runtime (`crate::data::runtime`) and the
//! integration-test core-loop runner call this ONE method so the replay
//! sequence never drifts between them.
//!
//! ## Crash injection
//!
//! Recovery is only idempotent if a crash PART WAY THROUGH it is, so the
//! sequence carries fail points a crash harness can arm through
//! `NODEDB_FAILPOINTS` (feature `failpoints`; `abort` kills the process the way
//! a real crash would):
//!
//! * `replay::before_engine_passes` — nothing applied yet.
//! * `replay::between_engine_passes` — one engine's pass complete, the next
//!   not started.
//! * `replay::kv_mid_pass` — part way through a single engine's records.
//! * `replay::between_standalone_and_redo` — every engine arm done but the
//!   graph edge arm.
//! * `replay::before_sync_hwm_pass` — every engine arm is done but the sync
//!   idempotency gate has not been rebuilt.

use nodedb_wal::{TombstoneSet, WalRecord};
use tracing::{error, info};

use super::core_loop::CoreLoop;
use super::core_loop::fail_stop::FailStopCause;

impl CoreLoop {
    /// Replay every WAL record class into this core's engines, in the exact
    /// order restart correctness requires. No-op when `records` is empty.
    ///
    /// `Err` when replay cannot bring the core to the state the WAL holds: a
    /// redo group that does not reconstitute, a committed record an arm
    /// cannot apply, a sync HWM stream that does not decode, or a batched
    /// install cursor boot cannot settle. The core applied nothing past the
    /// failure, and the caller must not serve it.
    ///
    /// The batched install cursors are read before the passes and dropped
    /// after them, an empty WAL included: replay completes each cursor's
    /// record (see `redo_apply::batched::durable::boot`).
    pub fn replay_all_wal(
        &mut self,
        records: &[WalRecord],
        num_cores: usize,
        tombstones: &TombstoneSet,
    ) -> crate::Result<()> {
        self.load_install_cursors()?;
        if records.is_empty() {
            self.forget_dropped_doc_configs();
            return self.finish_replayed_installs(records);
        }
        let core_id = self.core_id;

        // Replay decides every record handed to it before this core serves a
        // request or writes a checkpoint: it applies the record, or a stamp,
        // a tombstone or an abort marker says it must not. Every one of them
        // is therefore at or below the outcome floor once replay ends. Raised
        // before the passes so the records replay applies are not collected
        // one by one into the applied set.
        if let Some(wal_end) = records.iter().map(|record| record.header.lsn).max() {
            self.floors
                .applied_prefix
                .seed_replayed_through(crate::types::Lsn::new(wal_end));
        }

        // Every write a replay arm applies takes its record's vShard, the
        // vShard its live apply noted.
        self.record_stamps = super::core_loop::write_note::RecordStamps::from_wal(records);

        crate::fail_point!(self.fail_scope, "replay::before_engine_passes");

        // Every arm below installs a logged record.
        let previous_journaled = std::mem::replace(&mut self.apply_scope.journaled, true);
        let previous_replaying = std::mem::replace(&mut self.replaying_wal, true);

        // Every engine-bearing record class — standalone (autocommit) records
        // and the sub-records of committed `TransactionRedo` groups alike —
        // replays here in ONE globally LSN-ordered pass. Splitting the two
        // classes into separate passes inverts LSN order for any key written
        // both inside a transaction and by a later autocommit, and because redo
        // ops are absolute overwrites the older post-image would win.
        //
        // Fatal on error: a redo group that cannot be reconstituted is a
        // committed transaction that cannot be applied, and continuing would
        // open the database with a hole in the replayed suffix.
        // A committed record whose install has no outcome is judged at its
        // place in the stream, as its live install would have judged it.
        let replayed = self.replay_engines_judging(records, num_cores, tombstones);
        self.replaying_wal = previous_replaying;
        self.apply_scope.journaled = previous_journaled;
        // Replay is over: no arm applies a registered record again.
        self.record_stamps.clear();
        self.forget_replay_pins();
        self.forget_dropped_doc_configs();
        if let Err(e) = replayed {
            error!(
                core_id,
                error = %e,
                "StartupError: committed-transaction redo replay failed — \
                 refusing to start with an incompletely replayed WAL"
            );
            self.fail_stop_core(FailStopCause::ReplayRecordUnapplied, &e.to_string());
            return Err(e);
        }
        // A label version the replay could not commit halts the boot too.
        self.stop_on_edge_commit_fault();
        // A committed record an arm cannot apply halts every arm there.
        if let Some(e) = self.replay_halt_error() {
            return Err(e);
        }

        crate::fail_point!(self.fail_scope, "replay::before_sync_hwm_pass");

        // Reconstruct sync HWM maps from SyncSeqAdvance records so
        // post-restart deduplication is correct. Fatal on error —
        // a partially-recovered HWM is not safe to operate with.
        match crate::wal::replay::replay_sync_hwm_records(records) {
            Ok((maps, stats)) => {
                if stats.records > 0 {
                    info!(
                        core_id,
                        records = stats.records,
                        "sync HWM WAL replay complete"
                    );
                }
                self.install_sync_hwm_maps(maps);
                self.finish_replayed_installs(records)
            }
            Err(e) => {
                error!(
                    core_id,
                    error = %e,
                    "StartupError: sync HWM WAL replay failed — \
                     refusing to start with a partially-recovered idempotency gate"
                );
                self.fail_stop_core(FailStopCause::ReplayRecordUnapplied, &e.to_string());
                Err(e)
            }
        }
    }
}

#[cfg(test)]
#[path = "wal_replay_all_tests.rs"]
mod tests;
