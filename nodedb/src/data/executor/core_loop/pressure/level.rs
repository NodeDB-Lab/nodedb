// SPDX-License-Identifier: BUSL-1.1

//! The effective intake throttle of one Data Plane core.
//!
//! Engine memory pressure and response-ring utilization both map onto
//! [`ThrottleLevel`]. A core runs at the more restrictive of the two, and
//! every throttle knob is a pure function of that level.

use nodedb_bridge::backpressure::PressureState;
use nodedb_mem::PressureLevel;

/// SPSC drain batch size at [`ThrottleLevel::Full`].
pub const SPSC_READ_DEPTH_NORMAL: usize = 64;

/// SPSC drain batch size at [`ThrottleLevel::Throttled`].
pub const SPSC_READ_DEPTH_THROTTLED: usize = SPSC_READ_DEPTH_NORMAL / 2;

/// Reported floor at [`ThrottleLevel::Suspended`]. Intake stops there, so no
/// drain uses it as a batch size.
pub const SPSC_READ_DEPTH_SUSPENDED: usize = 1;

/// How restrictive a core's request intake currently is.
///
/// `Ord` is the combination rule: the core runs at the maximum over its
/// inputs, so no input relaxes a throttle another input still demands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ThrottleLevel {
    /// Full-speed intake — drain the baseline batch every tick.
    Full,
    /// Reduced intake, so in-flight work and the response ring catch up.
    Throttled,
    /// No new intake until the level drops. In-flight tasks still answer.
    Suspended,
}

impl ThrottleLevel {
    /// Every level, least to most restrictive, ordered by [`Self::index`].
    pub const ALL: [Self; 3] = [Self::Full, Self::Throttled, Self::Suspended];

    /// SPSC drain batch size at this level.
    pub const fn read_depth(self) -> usize {
        match self {
            Self::Full => SPSC_READ_DEPTH_NORMAL,
            Self::Throttled => SPSC_READ_DEPTH_THROTTLED,
            Self::Suspended => SPSC_READ_DEPTH_SUSPENDED,
        }
    }

    /// Whether the core stops draining new requests at this level.
    pub const fn suspends_reads(self) -> bool {
        matches!(self, Self::Suspended)
    }

    /// Stable metric label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Throttled => "throttled",
            Self::Suspended => "suspended",
        }
    }

    /// Position in [`Self::ALL`], for indexing per-level metric arrays.
    pub const fn index(self) -> usize {
        match self {
            Self::Full => 0,
            Self::Throttled => 1,
            Self::Suspended => 2,
        }
    }
}

/// Engine memory pressure never suspends SPSC intake: `Emergency` throttles
/// intake so reads, deletes, truncates, drops, purges, and `Register` drain
/// while growing writes fast-fail on arrival. Only a saturated response ring
/// suspends intake.
impl From<PressureLevel> for ThrottleLevel {
    fn from(level: PressureLevel) -> Self {
        match level {
            PressureLevel::Normal | PressureLevel::Warning => Self::Full,
            PressureLevel::Critical | PressureLevel::Emergency => Self::Throttled,
        }
    }
}

/// Every request taken in owes a response to this ring, so a ring the
/// Control Plane drains too slowly is a reason to take in less.
impl From<PressureState> for ThrottleLevel {
    fn from(state: PressureState) -> Self {
        match state {
            PressureState::Normal => Self::Full,
            PressureState::Throttled => Self::Throttled,
            PressureState::Suspended => Self::Suspended,
        }
    }
}

#[cfg(test)]
#[path = "level_tests.rs"]
mod tests;
