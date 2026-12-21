// SPDX-License-Identifier: BUSL-1.1

//! The dependent-read barrier events of one txn on one vShard, folded in the
//! order the vShard's data-group log holds them.
//!
//! Three kinds of entry reach a barrier through the log: a passive vShard's
//! read result or the refusal of its failed read, another participant's
//! `RETURNING` sequence changes, and the barrier's timeout. Every replica of
//! the vShard applies the log in one order, so every replica folds the same
//! events into the same [`BarrierLog`]:
//!
//! - A result below the timeout entry counts. One above it does not.
//! - The first read result or refusal of a passive vShard counts, and the
//!   first sequence changes of each `(plan, vShard)`. A later copy, from a
//!   re-proposal or a new leader, does not.
//!
//! [`BarrierLog::outcome`] is then the same on every replica: the read
//! barrier completes when every passive vShard's result counts, is refused
//! when a passive vShard's refusal counts, and times out when the timeout
//! entry came first. A `RETURNING` evaluation reads the counted sequence
//! changes the same way.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::meta::PassiveReadKeyId;
use nodedb_types::Value;

use crate::control::wal_replication::types::{FrozenSequenceEffect, PlanSequenceEffects};

/// Read values received from passive vShards, keyed by passive vShard.
/// `BTreeMap` for determinism.
pub type ReceivedReads = BTreeMap<u32, Vec<(PassiveReadKeyId, Value)>>;

/// Sequence changes received from other participants, keyed by
/// `(plan index, source vShard)`. `BTreeMap` iterates them in the order the
/// statements ran.
pub type ReceivedSequences = BTreeMap<(u32, u32), Vec<FrozenSequenceEffect>>;

/// One barrier entry of the data-group log.
#[derive(Debug, Clone, PartialEq)]
pub enum BarrierEvent {
    /// A passive vShard's read values.
    Read {
        passive_vshard: u32,
        values: Vec<(PassiveReadKeyId, Value)>,
    },
    /// A passive vShard's read failed. Its own vote carries the error.
    ReadRefused { passive_vshard: u32 },
    /// The sequence changes of plans another participant froze.
    Sequences {
        source_vshard: u32,
        plans: Vec<PlanSequenceEffects>,
    },
    /// The barrier's timeout.
    Timeout,
}

/// Where a barrier stands once its log is folded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierOutcome {
    /// Every passive vShard's result came before any timeout.
    Complete,
    /// A passive vShard's refusal came before any timeout: the txn cannot
    /// commit.
    Refused,
    /// The timeout came before a passive vShard's result.
    TimedOut,
    /// A passive vShard's result is still missing, and no timeout came.
    Waiting,
}

/// The barrier events of one txn, folded in log order.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BarrierLog {
    reads: ReceivedReads,
    /// The passive vShards whose read failed.
    refused_reads: BTreeSet<u32>,
    sequences: ReceivedSequences,
    /// The `(plan index, source vShard)` plans whose participant refused.
    refused: BTreeSet<(u32, u32)>,
    timed_out: bool,
}

impl BarrierLog {
    /// Whether folding `event` changes this log, before any timeout: a
    /// timeout, the first result of a passive vShard, or the first changes
    /// of a `(plan, vShard)`.
    pub fn accepts(&self, event: &BarrierEvent) -> bool {
        if self.timed_out {
            return false;
        }
        match event {
            BarrierEvent::Read { passive_vshard, .. }
            | BarrierEvent::ReadRefused { passive_vshard } => !self.holds_read(*passive_vshard),
            BarrierEvent::Sequences {
                source_vshard,
                plans,
            } => plans
                .iter()
                .any(|plan| !self.holds_plan((plan.plan_index, *source_vshard))),
            BarrierEvent::Timeout => true,
        }
    }

    /// Fold `event`, the next barrier entry of the log.
    pub fn note(&mut self, event: BarrierEvent) {
        if !self.accepts(&event) {
            return;
        }
        match event {
            BarrierEvent::Read {
                passive_vshard,
                values,
            } => {
                self.reads.insert(passive_vshard, values);
            }
            BarrierEvent::ReadRefused { passive_vshard } => {
                self.refused_reads.insert(passive_vshard);
            }
            BarrierEvent::Sequences {
                source_vshard,
                plans,
            } => {
                for plan in plans {
                    self.note_plan((plan.plan_index, source_vshard), plan.refused, plan.effects);
                }
            }
            BarrierEvent::Timeout => self.timed_out = true,
        }
    }

    /// Whether the log counted the read result or the refusal of
    /// `passive_vshard`.
    fn holds_read(&self, passive_vshard: u32) -> bool {
        self.reads.contains_key(&passive_vshard) || self.refused_reads.contains(&passive_vshard)
    }

    /// Whether the log counted the changes or the refusal of `key`.
    fn holds_plan(&self, key: (u32, u32)) -> bool {
        self.sequences.contains_key(&key) || self.refused.contains(&key)
    }

    /// Count the changes or the refusal of `key`, unless the log counted
    /// either already.
    fn note_plan(&mut self, key: (u32, u32), refused: bool, effects: Vec<FrozenSequenceEffect>) {
        if self.holds_plan(key) {
            return;
        }
        if refused {
            self.refused.insert(key);
        } else {
            self.sequences.insert(key, effects);
        }
    }

    /// Fold `later`, the events the log holds after every event of this one.
    pub fn extend(&mut self, later: BarrierLog) {
        if self.timed_out {
            return;
        }
        for (passive_vshard, values) in later.reads {
            if !self.holds_read(passive_vshard) {
                self.reads.insert(passive_vshard, values);
            }
        }
        for passive_vshard in later.refused_reads {
            if !self.holds_read(passive_vshard) {
                self.refused_reads.insert(passive_vshard);
            }
        }
        for (key, effects) in later.sequences {
            self.note_plan(key, false, effects);
        }
        for key in later.refused {
            self.note_plan(key, true, Vec::new());
        }
        self.timed_out = later.timed_out;
    }

    /// The events this log holds: one per counted result, one per counted
    /// plan's sequence changes, one for a timeout.
    pub fn event_count(&self) -> usize {
        self.reads.len()
            + self.refused_reads.len()
            + self.sequences.len()
            + self.refused.len()
            + usize::from(self.timed_out)
    }

    /// Whether the timeout entry is in the log: no later result counts.
    pub fn timed_out(&self) -> bool {
        self.timed_out
    }

    /// Whether the participant of plan `plan_index` on `source_vshard`
    /// refused before any timeout.
    pub fn sequence_refused(&self, plan_index: u32, source_vshard: u32) -> bool {
        self.refused.contains(&(plan_index, source_vshard))
    }

    /// The counted sequence changes of plan `plan_index` on
    /// `source_vshard`, when they arrived before any timeout.
    pub fn sequence_effects(
        &self,
        plan_index: u32,
        source_vshard: u32,
    ) -> Option<&[FrozenSequenceEffect]> {
        self.sequences
            .get(&(plan_index, source_vshard))
            .map(Vec::as_slice)
    }

    /// Where a barrier that waits for every vShard of `passive` stands.
    pub fn outcome(&self, passive: &BTreeSet<u32>) -> BarrierOutcome {
        if passive.iter().all(|vshard| self.reads.contains_key(vshard)) {
            BarrierOutcome::Complete
        } else if passive
            .iter()
            .any(|vshard| self.refused_reads.contains(vshard))
        {
            BarrierOutcome::Refused
        } else if self.timed_out {
            BarrierOutcome::TimedOut
        } else {
            BarrierOutcome::Waiting
        }
    }

    /// The vShards of `passive` whose result has not counted.
    pub fn missing(&self, passive: &BTreeSet<u32>) -> Vec<u32> {
        passive
            .iter()
            .copied()
            .filter(|vshard| !self.holds_read(*vshard))
            .collect()
    }

    /// Every counted read value, keyed by the row it names. `BTreeMap`
    /// iterates in one order on every replica.
    pub fn injected_reads(&self) -> BTreeMap<PassiveReadKeyId, Value> {
        self.reads
            .values()
            .flatten()
            .map(|(key_id, value)| (key_id.clone(), value.clone()))
            .collect()
    }

    /// The log as the bytes a stored barrier row holds.
    pub fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        let stored = StoredBarrierLog {
            reads: self
                .reads
                .iter()
                .map(|(vshard, values)| (*vshard, values.clone()))
                .collect(),
            refused_reads: self.refused_reads.iter().copied().collect(),
            sequences: self
                .sequences
                .iter()
                .map(|((plan_index, vshard), effects)| (*plan_index, *vshard, effects.clone()))
                .collect(),
            refused: self.refused.iter().copied().collect(),
            timed_out: self.timed_out,
        };
        zerompk::to_msgpack_vec(&stored).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("encode calvin barrier log: {e}"),
        })
    }

    /// The log a stored barrier row holds.
    pub fn from_bytes(bytes: &[u8]) -> crate::Result<Self> {
        let stored: StoredBarrierLog =
            zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("decode calvin barrier log: {e}"),
            })?;
        Ok(Self {
            reads: stored.reads.into_iter().collect(),
            refused_reads: stored.refused_reads.into_iter().collect(),
            sequences: stored
                .sequences
                .into_iter()
                .map(|(plan_index, vshard, effects)| ((plan_index, vshard), effects))
                .collect(),
            refused: stored.refused.into_iter().collect(),
            timed_out: stored.timed_out,
        })
    }
}

/// The stored form of a [`BarrierLog`].
#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
struct StoredBarrierLog {
    reads: Vec<(u32, Vec<(PassiveReadKeyId, Value)>)>,
    /// Each passive vShard whose read failed.
    refused_reads: Vec<u32>,
    /// `(plan index, source vShard, changes)`.
    sequences: Vec<(u32, u32, Vec<FrozenSequenceEffect>)>,
    /// `(plan index, source vShard)` of each refused plan.
    refused: Vec<(u32, u32)>,
    timed_out: bool,
}

#[cfg(test)]
#[path = "barrier_log_tests.rs"]
mod tests;
