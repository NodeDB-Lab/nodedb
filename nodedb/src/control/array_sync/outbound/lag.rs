// SPDX-License-Identifier: BUSL-1.1

//! The arrays a session's full delivery channel refused frames of.
//!
//! A refused frame leaves the array's cursor behind it. While a session holds
//! any refused array, its channel refuses every frame, so no later frame can
//! move a cursor past a refused one. The session recovers each refused array
//! with a catch-up from its cursor, then the channel accepts frames again.
//!
//! The set is bounded. Past [`MAX_LAGGED_ARRAYS`] arrays it is marked
//! overflowed, and the session closes as a slow consumer.

use std::collections::HashSet;

/// The most refused arrays one session holds before it overflows.
pub const MAX_LAGGED_ARRAYS: usize = 256;

/// What a session's delivery channel refused since its last recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaggedArrays {
    /// The channel refused no frame.
    Clear,
    /// The channel refused frames of these arrays.
    Arrays(Vec<String>),
    /// The channel refused frames of more arrays than the set holds. Some
    /// arrays are not named, so no in-session recovery is complete.
    Overflowed,
}

/// The refused arrays of one session.
#[derive(Debug, Default)]
pub(super) struct LagSet {
    arrays: HashSet<String>,
    overflowed: bool,
}

impl LagSet {
    /// Whether the channel refuses every frame.
    pub(super) fn is_lagged(&self) -> bool {
        self.overflowed || !self.arrays.is_empty()
    }

    /// Record a refused frame of `array`.
    pub(super) fn note(&mut self, array: &str) {
        if self.overflowed || self.arrays.contains(array) {
            return;
        }
        if self.arrays.len() >= MAX_LAGGED_ARRAYS {
            self.overflowed = true;
            self.arrays.clear();
            return;
        }
        self.arrays.insert(array.to_owned());
    }

    /// The refused arrays as they stand.
    pub(super) fn snapshot(&self) -> LaggedArrays {
        if self.overflowed {
            return LaggedArrays::Overflowed;
        }
        if self.arrays.is_empty() {
            return LaggedArrays::Clear;
        }
        LaggedArrays::Arrays(self.arrays.iter().cloned().collect())
    }

    /// Drop `recovered` from the set. An array refused again after the
    /// caller read the set stays, because the caller passes only the names
    /// it read.
    pub(super) fn release(&mut self, recovered: &[String]) {
        for array in recovered {
            self.arrays.remove(array);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_array_lags_until_released() {
        let mut set = LagSet::default();
        assert!(!set.is_lagged());
        set.note("a");
        set.note("a");
        assert!(set.is_lagged());
        assert_eq!(set.snapshot(), LaggedArrays::Arrays(vec!["a".into()]));
        set.release(&["a".into()]);
        assert!(!set.is_lagged());
        assert_eq!(set.snapshot(), LaggedArrays::Clear);
    }

    #[test]
    fn an_array_refused_after_the_read_stays() {
        let mut set = LagSet::default();
        set.note("a");
        let LaggedArrays::Arrays(read) = set.snapshot() else {
            panic!("one refused array");
        };
        set.note("b");
        set.release(&read);
        assert_eq!(set.snapshot(), LaggedArrays::Arrays(vec!["b".into()]));
    }

    #[test]
    fn past_the_bound_the_set_overflows() {
        let mut set = LagSet::default();
        for index in 0..=MAX_LAGGED_ARRAYS {
            set.note(&format!("array-{index}"));
        }
        assert_eq!(set.snapshot(), LaggedArrays::Overflowed);
        set.release(&[]);
        assert!(set.is_lagged(), "an overflowed set never clears in session");
    }
}
