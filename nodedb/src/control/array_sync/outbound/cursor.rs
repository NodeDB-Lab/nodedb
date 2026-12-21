// SPDX-License-Identifier: BUSL-1.1

//! Per-subscriber HLC cursor helpers.
//!
//! Thin decision functions over [`super::subscriber_state::SubscriberMap`]
//! that answer "should this op be sent?" and record that it was.

use nodedb_array::sync::hlc::Hlc;

use super::subscriber_state::SubscriberMap;

/// Return `true` if `op_hlc` has not yet been delivered to the subscriber.
///
/// An op is eligible when `op_hlc > last_pushed_hlc`, i.e. it arrived
/// after the subscriber's watermark.
///
/// The HLC's total ordering (physical_ms, logical, replica_id) guarantees
/// this is correct under any clock skew.
pub fn should_send(op_hlc: Hlc, last_pushed_hlc: Hlc) -> bool {
    op_hlc > last_pushed_hlc
}

/// Advance the subscriber cursor to `op_hlc` and persist.
///
/// Delegates to `SubscriberMap::mark_sent`.
pub fn mark_sent(map: &SubscriberMap, session_id: &str, array_name: &str, op_hlc: Hlc) {
    map.mark_sent(session_id, array_name, op_hlc);
}

#[cfg(test)]
#[path = "cursor_tests.rs"]
mod tests;
