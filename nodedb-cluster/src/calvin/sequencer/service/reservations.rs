// SPDX-License-Identifier: BUSL-1.1

//! Leader-side servicing of hot-key read reservations.

use tracing::{debug, warn};

use crate::calvin::sequencer::entry::SequencerEntry;
use crate::calvin::sequencer::reservation_inbox::ReservationRequest;
use crate::calvin::types::TxnIdWire;

use super::core::SequencerService;

impl SequencerService {
    /// Service every pending hot-key read-reservation request.
    ///
    /// Leader-only: the caller gates on `is_leader` and passes the epoch seed —
    /// `None` while the sequencer group is still replaying. For a `Reserve` with
    /// no owner this mints a stable `R = (epoch, position)` in the
    /// reservation band and proposes a `ReserveRead` entry; for a `Reserve` with
    /// an existing owner it echoes that id (no mint) and proposes an additional
    /// `ReserveRead` under it. `Release` fires a `ReleaseReservation` entry.
    ///
    /// Only the fresh mint needs `epoch` — a minted id is stamped with it and is
    /// subject to the same no-collision invariant as batch positions. Echoes and
    /// releases carry an identity that was already assigned, so they run
    /// unchanged while the seed is pending: holding a release back would keep a
    /// hot key reserved until lease GC even though this node is the leader and
    /// nothing about the release is unsafe. A mint that cannot be served drops
    /// its `reply`, which degrades that one caller to plain OCC immediately
    /// instead of parking it for the length of the replay.
    ///
    /// Minting reads only `epoch` plus the local band counter and ships the
    /// resulting id on the wire entry — replicas never recompute it, exactly
    /// like the batch position path in `validate_batch_with_assignments`.
    /// No wall-clock, no per-replica divergence.
    pub(super) fn process_reservations(&mut self, epoch: Option<u64>) {
        let mut requests: Vec<ReservationRequest> = Vec::new();
        self.reservation_receiver.drain_into(&mut requests);

        for request in requests {
            match request {
                ReservationRequest::Reserve {
                    key,
                    vshard,
                    owner,
                    reply,
                } => {
                    let owner_id = match owner {
                        // Reserve an additional key under an existing R: echo it,
                        // no mint.
                        Some(existing) => existing,
                        // Mint a fresh R for a new interactive txn.
                        None => {
                            // No seeded epoch yet: refuse this one mint rather
                            // than stamping an id under an epoch that may
                            // collide with committed history. Dropping `reply`
                            // degrades the caller to OCC now; a later tick mints
                            // normally once the group has replayed.
                            let Some(epoch) = epoch else {
                                debug!(
                                    "sequencer epoch seed still pending; refusing to mint a \
                                     reservation id, caller falls back to OCC"
                                );
                                drop(reply);
                                continue;
                            };
                            // Sync the band counter from Raft-replicated state
                            // whenever entering a new epoch so positions stay
                            // strictly above any committed reservation even if
                            // no EpochBatch advanced `last_applied_epoch`.
                            if self.reservation_epoch != Some(epoch) {
                                let sm_next = self
                                    .state_machine
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .next_reservation_position(epoch);
                                self.sync_reservation_seed(epoch, sm_next);
                            }
                            let Some(position) = self.next_reservation_position else {
                                // Band exhausted within one epoch (pathological:
                                // 2^31 reservations with no committed txn to
                                // advance the epoch). Refuse rather than wrap
                                // into the batch band; dropping `reply` degrades
                                // the caller to OCC.
                                warn!(
                                    epoch,
                                    "reservation band exhausted within epoch; \
                                     refusing reservation, caller falls back to OCC"
                                );
                                drop(reply);
                                continue;
                            };
                            self.next_reservation_position = position.checked_add(1);
                            TxnIdWire { epoch, position }
                        }
                    };

                    match self.propose_entry(&SequencerEntry::ReserveRead {
                        owner: owner_id,
                        vshard,
                        key,
                    }) {
                        Ok(_) => {
                            let _ = reply.send(owner_id);
                        }
                        Err(e) => {
                            warn!(error = %e, "reservation propose failed; caller falls back to OCC");
                            // Drop `reply` implicitly at scope end → caller degrades.
                        }
                    }
                }
                ReservationRequest::Release {
                    owner,
                    vshard,
                    reason,
                } => {
                    if let Err(e) = self.propose_entry(&SequencerEntry::ReleaseReservation {
                        owner,
                        vshard,
                        reason,
                    }) {
                        warn!(error = %e, "reservation release propose failed");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::core::RESERVATION_POSITION_BAND;
    use super::super::core::tests::{Harness, elect, make_harness};
    use crate::calvin::sequencer::config::SEQUENCER_GROUP_ID;
    use crate::calvin::sequencer::entry::SequencerEntry;
    use crate::calvin::types::{LockKeyWire, TxnIdWire};

    fn sample_key(suffix: &[u8]) -> LockKeyWire {
        LockKeyWire::Kv {
            collection: "sessions".to_owned(),
            key: suffix.to_vec(),
        }
    }

    fn flush_raft_and_apply(harness: &Harness) -> Vec<(u64, Vec<u8>)> {
        let mut applied_entries = Vec::new();
        for _ in 0..2 {
            let mut mr = harness.multi_raft.lock().unwrap_or_else(|p| p.into_inner());
            // A commit lands in whichever tick runs after the disk made the
            // entry durable. Under load that is the first tick, so both
            // ticks' output is applied.
            let first = mr.tick().expect("tick");
            mr.wait_all_durable_blocking().expect("durable");
            let second = mr.tick().expect("tick after durable");
            for ready in [first, second] {
                for (gid, group_ready) in ready.groups {
                    if gid != SEQUENCER_GROUP_ID {
                        continue;
                    }
                    let mut sm = harness
                        .state_machine
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    for entry in &group_ready.committed_entries {
                        if !entry.data.is_empty() {
                            sm.apply(entry.index, &entry.data);
                            applied_entries.push((entry.index, entry.data.clone()));
                        }
                    }
                    if let Some(last) = group_ready.committed_entries.last() {
                        mr.advance_applied(gid, last.index)
                            .expect("advance applied");
                    }
                }
            }
        }
        applied_entries
    }

    /// Flush until `count` entries have committed and applied. The commit of a
    /// proposal reaches the ready batch a tick or more after its write is
    /// durable, so a fixed number of flushes can return before it lands.
    fn flush_until_applied(harness: &Harness, count: usize) -> Vec<(u64, Vec<u8>)> {
        let mut applied = Vec::new();
        for _ in 0..200 {
            applied.extend(flush_raft_and_apply(harness));
            if applied.len() >= count {
                return applied;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        panic!("{count} entries did not commit; only {} did", applied.len());
    }

    /// Mint a reservation id for `key`, retrying while the sequencer group has
    /// not replayed. A mint with no epoch seed drops its reply, so the request
    /// is submitted again after the group has flushed.
    fn mint_reservation(harness: &mut Harness, key: &[u8]) -> TxnIdWire {
        for _ in 0..200 {
            let rx = harness
                .reservations
                .submit_reserve(sample_key(key), 1, None)
                .expect("enqueue reservation");
            flush_raft_and_apply(harness);
            harness.service.tick();
            if let Ok(id) = rx.blocking_recv() {
                return id;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        panic!("the sequencer never seeded an epoch to mint a reservation id");
    }

    /// Two sessions must never receive the same reservation ID across a
    /// leader change or restart even when no `EpochBatch` committed to advance
    /// `last_applied_epoch`.
    #[test]
    fn reservation_ids_never_collide_across_leader_change_or_restart() {
        let mut leader1 = make_harness();
        elect(&leader1.multi_raft);
        flush_raft_and_apply(&leader1);

        let r1 = mint_reservation(&mut leader1, b"k1");
        assert_eq!(r1.epoch, 0);
        assert_eq!(r1.position, RESERVATION_POSITION_BAND);
        let committed = flush_until_applied(&leader1, 1);

        // No EpochBatch committed, so `last_applied_epoch` is still None.
        assert_eq!(
            leader1
                .state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .last_applied_epoch(),
            None
        );

        // Leader change / restart: a fresh SequencerService replays committed
        // entries from the Raft log and must mint strictly above `r1`.
        let mut leader2 = make_harness();
        elect(&leader2.multi_raft);
        flush_raft_and_apply(&leader2);
        {
            let mut sm = leader2
                .state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let base = sm.current_committed_index().unwrap_or(0);
            for (offset, (_idx, bytes)) in committed.iter().enumerate() {
                sm.apply(base + offset as u64 + 1, bytes);
            }
        }

        let r2 = mint_reservation(&mut leader2, b"k2");
        assert_eq!(r2.epoch, r1.epoch);
        assert_ne!(r1, r2);
        assert!(r2.position > r1.position);

        // Snapshot restore into a third restarted leader also advances past r2.
        let snapshot = {
            let mut sm = leader2
                .state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let next_idx = sm.current_committed_index().unwrap_or(0) + 1;
            let bytes = zerompk::to_msgpack_vec(&SequencerEntry::ReserveRead {
                owner: r2,
                vshard: 1,
                key: sample_key(b"k2"),
            })
            .expect("encode");
            sm.apply(next_idx, &bytes);
            sm.capture_snapshot(next_idx)
        };
        let mut leader3 = make_harness();
        elect(&leader3.multi_raft);
        flush_raft_and_apply(&leader3);
        {
            let mut sm = leader3
                .state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let bytes = snapshot.encode().expect("encode");
            let decoded =
                crate::calvin::sequencer::state_machine::SequencerSnapshot::decode(&bytes)
                    .expect("decode");
            sm.restore_snapshot(decoded);
        }
        let r3 = mint_reservation(&mut leader3, b"k3");
        assert_eq!(r3.epoch, r2.epoch);
        assert!(r3.position > r2.position);
    }

    #[test]
    fn exhausted_reservation_band_refuses_mint_and_degrades_to_occ() {
        let mut harness = make_harness();
        elect(&harness.multi_raft);
        flush_raft_and_apply(&harness);
        {
            let mut sm = harness
                .state_machine
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let idx = sm.current_committed_index().unwrap_or(0) + 1;
            let bytes = zerompk::to_msgpack_vec(&SequencerEntry::ReserveRead {
                owner: TxnIdWire {
                    epoch: 0,
                    position: u32::MAX,
                },
                vshard: 1,
                key: sample_key(b"max"),
            })
            .expect("encode");
            sm.apply(idx, &bytes);
        }

        let rx = harness
            .reservations
            .submit_reserve(sample_key(b"overflow"), 1, None)
            .expect("enqueue");
        harness.service.tick();
        assert!(rx.blocking_recv().is_err());
    }
}
