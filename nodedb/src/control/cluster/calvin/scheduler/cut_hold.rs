// SPDX-License-Identifier: BUSL-1.1

//! The ordered cuts whose barrier one vShard's scheduler waits for.
//!
//! A cut marker that carries a barrier arrives between two epoch batches, as
//! every marker does. Every transaction of an epoch at or below the highest
//! epoch delivered before the marker came before it. Its slice installed
//! before the scheduler passed the marker, so its redo sits before the
//! group's barrier. Every transaction of a later epoch came after the
//! marker: its redo waits until this node applied the group's barrier. A
//! transaction before the marker never waits on it, so the hold never keeps
//! the marker from passing, nor the barrier from being placed.
//!
//! Every replica tracks the same cuts, so a new leader holds the same
//! transactions. A copy of a tracked cut, which the cut proposes again when
//! a leader change can drop its marker, changes nothing: the first copy
//! placed the cut.

use crate::control::backup::cut_order::OrderedCut;

/// A cut whose barrier the scheduler waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeldCut {
    cut: OrderedCut,
    /// The highest epoch delivered before the cut's marker, `None` when none
    /// was: then every transaction came after it.
    through: Option<u64>,
}

/// The cuts one scheduler holds later redo for, in arrival order.
#[derive(Debug, Default)]
pub struct CutHolds {
    held: Vec<HeldCut>,
}

impl CutHolds {
    /// Hold for `cut`, whose marker arrived after epochs up to `through`.
    /// Returns `false` for a copy of a cut already held.
    pub fn receive(&mut self, cut: OrderedCut, through: Option<u64>) -> bool {
        let key = cut.key();
        if self.held.iter().any(|held| held.cut.key() == key) {
            return false;
        }
        self.held.push(HeldCut { cut, through });
        true
    }

    /// Whether a transaction of `epoch` waits for a held cut's barrier.
    pub fn holds(&self, epoch: u64) -> bool {
        self.held
            .iter()
            .any(|held| held.through.is_none_or(|through| through < epoch))
    }

    /// Stop holding for every cut `ended` names. Returns whether any ended.
    pub fn end(&mut self, mut ended: impl FnMut(&OrderedCut) -> bool) -> bool {
        let before = self.held.len();
        self.held.retain(|held| !ended(&held.cut));
        self.held.len() != before
    }

    /// Every held cut, in arrival order.
    pub fn cuts(&self) -> impl Iterator<Item = &OrderedCut> {
        self.held.iter().map(|held| &held.cut)
    }

    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }
}

#[cfg(test)]
#[path = "cut_hold_tests.rs"]
mod tests;
