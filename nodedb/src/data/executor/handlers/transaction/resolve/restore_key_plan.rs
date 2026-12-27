// SPDX-License-Identifier: BUSL-1.1

//! The versions a RESTORE installs for one restored key.
//!
//! A columnar primary key or a vector row restores as one key. The backup
//! holds every version of the key with its `[sys_from, sys_to)` interval. The
//! resolve reads the destination's newest ordinal for the key at the
//! transaction's turn: the newest `sys_from` or `sys_to` any version holds.
//!
//! * The destination holds nothing: every backed-up version installs at its
//!   own interval.
//! * The destination's newest ordinal is above the RESTORE's cut: a write
//!   after the RESTORE began. The key keeps it, and nothing installs.
//! * Otherwise every backed-up version that starts above the destination's
//!   newest ordinal installs at its own interval. The first one ends the
//!   destination's current version at its `sys_from`.
//! * When no backed-up version starts above it, the backup's current state
//!   is set again once, one above the destination's newest ordinal and at
//!   least the transaction's ordinal. A destination already at the backup's
//!   newest ordinal, or absent where the backup ends absent, stays as it is.
//!
//! The outcome is the RESTORE applied whole at its cut, then every later
//! write of the key. An install never ends a version at an ordinal below its
//! start, so every interval the key holds stays well formed.

/// The interval of one backed-up version: `sys_to` is `None` while open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BackedUpSpan {
    pub sys_from: i64,
    pub sys_to: Option<i64>,
}

/// What a RESTORE installs for one key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyRestore {
    /// Nothing installs.
    Keep,
    /// The backed-up versions from index `from` on install at their own
    /// intervals.
    Versions { from: usize },
    /// The backup's current state is set again at `at`. An open newest
    /// version installs open at `at`. A key the backup ends absent installs
    /// its newest version as `[at, at)`, which ends the destination's
    /// current version and is visible at no cut.
    SetAgain { at: i64 },
}

/// The plan for a key whose backed-up versions are `spans`, ascending by
/// `sys_from`. `dest_newest` is the destination's newest ordinal for the
/// key, and `dest_live` whether it holds a current version. `applied` is the
/// transaction's ordinal and `cut` the RESTORE's cut.
pub(super) fn plan_key(
    spans: &[BackedUpSpan],
    dest_newest: Option<i64>,
    dest_live: bool,
    applied: i64,
    cut: i64,
) -> KeyRestore {
    let Some(newest) = spans.last() else {
        return KeyRestore::Keep;
    };
    let Some(dest) = dest_newest else {
        return KeyRestore::Versions { from: 0 };
    };
    if dest > cut {
        return KeyRestore::Keep;
    }
    if let Some(from) = spans.iter().position(|span| span.sys_from > dest) {
        return KeyRestore::Versions { from };
    }
    let backup_newest = newest.sys_to.unwrap_or(newest.sys_from);
    let backup_live = newest.sys_to.is_none();
    if (dest == backup_newest && dest_live == backup_live) || (!backup_live && !dest_live) {
        return KeyRestore::Keep;
    }
    KeyRestore::SetAgain {
        at: applied.max(dest.saturating_add(1)),
    }
}

#[cfg(test)]
#[path = "restore_key_plan_tests.rs"]
mod tests;
