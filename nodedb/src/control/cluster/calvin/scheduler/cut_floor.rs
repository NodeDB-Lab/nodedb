// SPDX-License-Identifier: BUSL-1.1

//! Backup cut markers as one vShard's scheduler receives them.
//!
//! A cut marker arrives between two epoch batches, so every transaction of
//! an epoch at or below the highest epoch delivered before the marker came
//! before it, and every transaction of a later epoch came after it. A
//! transaction after a marker commits above the marker's watermark: a
//! restore of the backup that placed the marker refuses it. A transaction
//! before the marker finishes before the scheduler reports the marker, so the
//! backup holds it.
//!
//! The commit HLC of a transaction is the instant its epoch was created,
//! read once on the sequencer leader and replicated with the batch, raised to
//! the floor of every marker it came after. Replicas of a vShard receive the
//! same inputs in the same order, so they stamp every transaction alike.

use super::recovery::NOT_YET_APPLIED_EPOCH;

/// Nanoseconds per millisecond, to express an epoch's millisecond wall time
/// on the nanosecond HLC scale.
const NANOS_PER_MILLI: u64 = 1_000_000;

/// The furthest a marker floor can lead the instant of the epoch it raises.
/// A node accepts a remote HLC up to [`nodedb_types::MAX_CLOCK_SKEW_NS`]
/// ahead of its wall clock, so a marker can lead its node's wall clock by
/// that much. The node's wall clock can lead the sequencer leader's by that
/// much again. A floor further ahead is no time at all, and the epoch keeps
/// its own instant instead. Both values are replicated, so every replica
/// takes the same choice.
const MAX_FLOOR_LEAD_NS: u64 = nodedb_types::MAX_CLOCK_SKEW_NS.saturating_mul(2);

/// Set once a floor was dropped, so the warning is logged once per process.
static FLOOR_DROP_WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A marker whose floor applies to the epochs above `through`.
#[derive(Debug, Clone, Copy)]
struct Marker {
    through: u64,
    floor: u64,
    /// The lowest floor bound of an epoch after the marker, `0` when unknown.
    after_bound: u64,
}

/// A marker the scheduler has not reported yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitingCut {
    /// The marker's watermark.
    pub hlc: u64,
    /// The highest epoch delivered before the marker. The marker passes once
    /// every epoch at or below it is fully applied.
    pub through: u64,
}

/// The cut markers one scheduler received.
///
/// A folded floor applies to every epoch that can still commit. Each one
/// keeps its own value: an epoch drops the floors past its own bound, so a
/// far floor never hides a near one. Every epoch that can still commit came
/// after every folded marker, so its instant lies above the instant of each
/// one, and its bound is at least `min_bound`. Of the folded floors at or
/// below `min_bound`, every such epoch keeps them all, so only the highest
/// of them is kept. The others are floors above `min_bound`: a marker minted
/// while no later epoch instant was applied, or a floor from a clock error.
#[derive(Debug, Default)]
pub struct CutFloors {
    /// The folded floors, ascending, each value once.
    folded: Vec<u64>,
    /// The lowest bound of an epoch that can still commit.
    min_bound: u64,
    /// Markers not folded yet, in arrival order.
    markers: Vec<Marker>,
    /// Markers not reported yet.
    waiting: Vec<WaitingCut>,
}

/// The epoch instant of `epoch_system_ms` on the HLC scale, and the highest
/// floor an epoch with that instant keeps. An epoch with no instant keeps
/// every floor.
fn instant_and_bound(epoch_system_ms: i64) -> (u64, u64) {
    let created = u64::try_from(epoch_system_ms)
        .unwrap_or(0)
        .saturating_mul(NANOS_PER_MILLI);
    let bound = if created > 0 {
        created.saturating_add(MAX_FLOOR_LEAD_NS)
    } else {
        u64::MAX
    };
    (created, bound)
}

impl CutFloors {
    /// Receive a marker carrying `hlc`, after epochs up to `highest_seen`
    /// were delivered (`None` when none was). `instant_ms` is the epoch
    /// instant the sequencer applied before the marker, when known: every
    /// later epoch carries a higher one. Returns `true` when every
    /// transaction before it finished already: nothing came before it.
    pub fn receive(
        &mut self,
        hlc: u64,
        highest_seen: Option<u64>,
        instant_ms: Option<i64>,
    ) -> bool {
        let floor = hlc.saturating_add(1);
        let after_bound = match instant_ms {
            Some(ms) if ms > 0 => instant_and_bound(ms).1,
            _ => 0,
        };
        match highest_seen {
            None => {
                self.fold_floor(floor, after_bound);
                self.prune();
                true
            }
            Some(through) => {
                self.markers.push(Marker {
                    through,
                    floor,
                    after_bound,
                });
                self.waiting.push(WaitingCut { hlc, through });
                false
            }
        }
    }

    /// The commit HLC of a transaction of `epoch` whose epoch was created at
    /// `epoch_system_ms`.
    pub fn commit_hlc(&self, epoch: u64, epoch_system_ms: i64) -> u64 {
        let (created, bound) = instant_and_bound(epoch_system_ms);
        let kept = self.folded.partition_point(|&floor| floor <= bound);
        let mut dropped = self.folded.get(kept).copied();
        let folded = kept.checked_sub(1).map_or(0, |last| self.folded[last]);
        let floor = self
            .markers
            .iter()
            .filter(|marker| marker.through < epoch)
            .map(|marker| marker.floor)
            .filter(|&floor| {
                let kept = floor <= bound;
                if !kept {
                    dropped = Some(floor);
                }
                kept
            })
            .fold(folded, u64::max);
        if let Some(floor) = dropped
            && !FLOOR_DROP_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::warn!(
                epoch,
                floor,
                created,
                "calvin scheduler: a cut marker floor is no wall time; \
                 transactions keep their epoch instant over it"
            );
        }
        created.max(floor)
    }

    /// Take every waiting marker whose epochs are fully applied, given the
    /// test `fully_applied_through`. Returns their watermarks.
    pub fn take_passed(&mut self, fully_applied_through: impl Fn(u64) -> bool) -> Vec<u64> {
        let mut passed = Vec::new();
        self.waiting.retain(|cut| {
            if fully_applied_through(cut.through) {
                passed.push(cut.hlc);
                false
            } else {
                true
            }
        });
        passed
    }

    /// Fold every marker whose floor covers all epochs above `fully_applied`
    /// into the folded floors. No transaction of an epoch at or below
    /// `fully_applied` commits again, so only the epochs above it need the
    /// markers told apart.
    pub fn fold(&mut self, fully_applied: u64) {
        if fully_applied == NOT_YET_APPLIED_EPOCH {
            return;
        }
        let mut folding = Vec::new();
        self.markers.retain(|marker| {
            let folds = marker.through <= fully_applied;
            if folds {
                folding.push(*marker);
            }
            !folds
        });
        if folding.is_empty() {
            return;
        }
        for marker in folding {
            self.fold_floor(marker.floor, marker.after_bound);
        }
        self.prune();
    }

    /// Add `floor` to the folded floors. Every epoch that can still commit
    /// came after its marker, so its bound is at least `after_bound`.
    fn fold_floor(&mut self, floor: u64, after_bound: u64) {
        if let Err(at) = self.folded.binary_search(&floor) {
            self.folded.insert(at, floor);
        }
        self.min_bound = self.min_bound.max(after_bound);
    }

    /// Keep only the highest folded floor at or below `min_bound`. Every
    /// epoch that can still commit keeps it over the lower ones.
    fn prune(&mut self) {
        let at_or_below = self
            .folded
            .partition_point(|&floor| floor <= self.min_bound);
        if at_or_below > 1 {
            self.folded.drain(..at_or_below - 1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_after_a_marker_commits_above_its_watermark() {
        let mut floors = CutFloors::default();
        assert!(!floors.receive(5_000_000_000, Some(7), None));
        assert_eq!(
            floors.commit_hlc(7, 1),
            NANOS_PER_MILLI,
            "epoch 7 came before"
        );
        assert_eq!(floors.commit_hlc(8, 1), 5_000_000_001, "epoch 8 came after");
        assert_eq!(
            floors.commit_hlc(8, 9_000),
            9_000 * NANOS_PER_MILLI,
            "a later creation instant stands"
        );
    }

    #[test]
    fn a_floor_far_past_the_epoch_instant_does_not_stamp_the_transaction() {
        let mut floors = CutFloors::default();
        floors.receive(5_000_000_000, Some(3), None);
        floors.receive(17_000_000_000_000_000_000, Some(5), None);
        let created_ms = 1_797_000_000_000;
        assert_eq!(
            floors.commit_hlc(6, created_ms),
            created_ms as u64 * NANOS_PER_MILLI,
            "the far floor is dropped and the epoch keeps its instant"
        );
        assert_eq!(
            floors.commit_hlc(4, 1),
            5_000_000_001,
            "a floor near the epoch instant still stamps"
        );
    }

    #[test]
    fn a_far_floor_does_not_drop_a_near_one() {
        let created_ms: i64 = 1_797_000_000_000;
        let created = created_ms as u64 * NANOS_PER_MILLI;
        let mut floors = CutFloors::default();
        floors.receive(created + 1_000_000_000, Some(3), None);
        floors.receive(17_000_000_000_000_000_000, Some(4), None);
        assert_eq!(
            floors.commit_hlc(5, created_ms),
            created + 1_000_000_001,
            "the near floor still stamps the transaction"
        );
    }

    #[test]
    fn a_floor_past_the_accepted_skew_does_not_stamp() {
        let created_ms: i64 = 1_797_000_000_000;
        let created = created_ms as u64 * NANOS_PER_MILLI;
        let mut floors = CutFloors::default();
        floors.receive(created + MAX_FLOOR_LEAD_NS + 1_000, Some(3), None);
        assert_eq!(floors.commit_hlc(4, created_ms), created);
    }

    #[test]
    fn a_marker_passes_once_its_epochs_are_fully_applied() {
        let mut floors = CutFloors::default();
        floors.receive(100, Some(3), None);
        floors.receive(200, Some(5), None);
        assert_eq!(floors.take_passed(|through| through <= 4), vec![100]);
        assert_eq!(
            floors.take_passed(|through| through <= 4),
            Vec::<u64>::new()
        );
        assert_eq!(floors.take_passed(|through| through <= 5), vec![200]);
    }

    #[test]
    fn a_marker_before_any_epoch_passes_at_once_and_raises_every_epoch() {
        let mut floors = CutFloors::default();
        assert!(floors.receive(100, None, None));
        assert_eq!(floors.commit_hlc(0, 0), 101);
        assert!(floors.take_passed(|_| false).is_empty());
    }

    #[test]
    fn folding_keeps_every_later_stamp() {
        let mut floors = CutFloors::default();
        floors.receive(100, Some(3), None);
        floors.receive(50, Some(6), None);
        let before: Vec<u64> = (4..9).map(|epoch| floors.commit_hlc(epoch, 0)).collect();
        floors.fold(4);
        let after: Vec<u64> = (5..9).map(|epoch| floors.commit_hlc(epoch, 0)).collect();
        assert_eq!(&before[1..], &after[..]);
        floors.fold(NOT_YET_APPLIED_EPOCH);
        assert_eq!(floors.commit_hlc(7, 0), 101);
    }

    /// A near and a far floor fold together. Every later epoch stamps the
    /// same before and after the fold, so replicas that fold at different
    /// times agree.
    #[test]
    fn folding_a_far_floor_keeps_the_near_one() {
        let created_ms: i64 = 1_797_000_000_000;
        let created = created_ms as u64 * NANOS_PER_MILLI;
        let near = created + 1_000_000_000;
        let mut floors = CutFloors::default();
        floors.receive(near, Some(3), None);
        floors.receive(17_000_000_000_000_000_000, Some(4), None);
        let before = floors.commit_hlc(5, created_ms);
        floors.fold(4);
        let after = floors.commit_hlc(5, created_ms);
        assert_eq!(before, near + 1, "the near floor stamps before the fold");
        assert_eq!(after, before, "the fold changed the stamp of epoch 5");
        assert_eq!(
            floors.commit_hlc(6, 0),
            17_000_000_000_000_000_001,
            "an epoch with no instant still keeps every floor"
        );
    }

    /// A far floor received before any epoch does not hide a near one.
    #[test]
    fn a_far_floor_before_any_epoch_keeps_the_near_one() {
        let created_ms: i64 = 1_797_000_000_000;
        let created = created_ms as u64 * NANOS_PER_MILLI;
        let mut floors = CutFloors::default();
        floors.receive(created + 1_000_000_000, None, None);
        floors.receive(17_000_000_000_000_000_000, None, None);
        assert_eq!(floors.commit_hlc(1, created_ms), created + 1_000_000_001);
    }

    /// A floor up to twice the accepted skew past the epoch instant still
    /// stamps: the marker's HLC and its node's wall clock can each lead.
    #[test]
    fn a_floor_within_twice_the_accepted_skew_stamps() {
        let created_ms: i64 = 1_797_000_000_000;
        let created = created_ms as u64 * NANOS_PER_MILLI;
        let lead = nodedb_types::MAX_CLOCK_SKEW_NS + 1_000_000;
        let mut floors = CutFloors::default();
        floors.receive(created + lead, Some(3), None);
        assert_eq!(floors.commit_hlc(4, created_ms), created + lead + 1);
    }

    /// Folded floors below the lowest bound of a later epoch collapse to the
    /// highest of them, and no later stamp changes.
    #[test]
    fn folded_floors_stay_bounded_and_keep_every_later_stamp() {
        let start_ms: i64 = 1_797_000_000_000;
        let mut floors = CutFloors::default();
        // Each marker leads the epoch instant applied before it by 3 s.
        for step in 0..200u64 {
            let instant_ms = start_ms + i64::try_from(step).expect("small") * 1_000;
            let hlc =
                u64::try_from(instant_ms).expect("positive") * NANOS_PER_MILLI + 3_000_000_000;
            floors.receive(hlc, Some(step), Some(instant_ms));
        }
        let far = 17_000_000_000_000_000_000;
        floors.receive(far, Some(200), Some(start_ms + 199_500));
        let later_ms = start_ms + 200_000;
        let near_top =
            u64::try_from(start_ms + 199_000).expect("positive") * NANOS_PER_MILLI + 3_000_000_001;
        assert_eq!(floors.commit_hlc(201, later_ms), near_top);
        let before: Vec<u64> = [(201, later_ms), (202, later_ms + 9_000), (203, 0)]
            .iter()
            .map(|&(epoch, ms)| floors.commit_hlc(epoch, ms))
            .collect();
        floors.fold(200);
        let after: Vec<u64> = [(201, later_ms), (202, later_ms + 9_000), (203, 0)]
            .iter()
            .map(|&(epoch, ms)| floors.commit_hlc(epoch, ms))
            .collect();
        assert_eq!(before, after, "the fold changed a later stamp");
        assert!(
            floors.folded.len() <= 2,
            "folded floors grow with every marker: {}",
            floors.folded.len()
        );
        assert!(floors.folded.contains(&(far + 1)), "the far floor stays");
    }
}
