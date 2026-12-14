// SPDX-License-Identifier: Apache-2.0

//! Window frame bound resolution.
//!
//! Given the current row position, the partition length, the frame spec, and
//! (for RANGE/GROUPS) order-by values, this module resolves a frame to a
//! concrete `[start_idx, end_idx]` inclusive range into the partition's index
//! array.

use nodedb_types::Value;

use super::helpers::as_f64;
use super::spec::{FrameBound, WindowFrame};
use crate::value_ops::sort_peers;

/// Resolve the frame for row at position `pos` in a partition of `len` rows.
///
/// Returns `Some((start_idx, end_idx))` with `start_idx <= end_idx < len`, or
/// `None` when the frame is empty (for example, inverted or out-of-range bounds).
///
/// Arguments:
/// - `frame`: the `WindowFrame` from the spec.
/// - `pos`: current row's position within the partition (0-based).
/// - `len`: total number of rows in the partition.
/// - `order_values`: the ORDER BY column value for each row in partition order
///   (needed for RANGE numeric offsets). Empty slice is fine when no numeric
///   offsets are used.
/// - `peer_groups`: for each row, its zero-based peer-group index (needed for
///   GROUPS mode). Computed once per partition by `build_peer_groups`.
///   Empty slice is fine when mode != "groups".
pub(super) fn evaluate_frame_bounds(
    frame: &WindowFrame,
    pos: usize,
    len: usize,
    order_values: &[Value],
    peer_groups: &[usize],
    ascending: bool,
) -> Option<(usize, usize)> {
    if len == 0 || pos >= len {
        return None;
    }
    match frame.mode.as_str() {
        "rows" => rows_bounds(&frame.start, &frame.end, pos, len),
        "range" => range_bounds(&frame.start, &frame.end, pos, len, order_values, ascending),
        "groups" => groups_bounds(&frame.start, &frame.end, pos, len, peer_groups),
        // Unrecognised mode treated as full-partition — the planner must have
        // validated the mode; reaching here with an unknown value is a bug.
        _ => Some((0, len - 1)),
    }
}

/// Build a per-row peer-group index array for a partition.
///
/// Two rows are in the same peer group when their order-by values are peers
/// (see [`sort_peers`]). The returned vec has the same length as the
/// partition; each element is the zero-based group index of that row.
pub(super) fn build_peer_groups(order_values: &[Value]) -> Vec<usize> {
    let mut groups = Vec::with_capacity(order_values.len());
    let mut current_group = 0usize;
    for (i, val) in order_values.iter().enumerate() {
        if i > 0 && !sort_peers(val, &order_values[i - 1]) {
            current_group += 1;
        }
        groups.push(current_group);
    }
    groups
}

/// Resolve `[start, end]` frame offsets within `0..=max` without overflow.
fn resolve_window_bounds(
    start: &FrameBound,
    end: &FrameBound,
    current: usize,
    max: usize,
) -> Option<(usize, usize)> {
    let start_pos = match start {
        FrameBound::UnboundedPreceding => 0,
        FrameBound::Preceding(n) => {
            let offset = usize::try_from(*n).unwrap_or(usize::MAX);
            current.saturating_sub(offset)
        }
        FrameBound::CurrentRow => current,
        FrameBound::Following(n) => {
            let offset = usize::try_from(*n).ok()?;
            let pos = current.saturating_add(offset);
            if pos > max || offset > max.saturating_sub(current) {
                return None;
            }
            pos
        }
        FrameBound::UnboundedFollowing => max,
    };

    let end_pos = match end {
        FrameBound::UnboundedPreceding => 0,
        FrameBound::Preceding(n) => {
            let offset = usize::try_from(*n).ok()?;
            if offset > current {
                return None;
            }
            current - offset
        }
        FrameBound::CurrentRow => current,
        FrameBound::Following(n) => {
            let offset = usize::try_from(*n).unwrap_or(usize::MAX);
            current.saturating_add(offset).min(max)
        }
        FrameBound::UnboundedFollowing => max,
    };

    (start_pos <= end_pos).then_some((start_pos, end_pos))
}

// ── ROWS ─────────────────────────────────────────────────────────────────────

pub(super) fn rows_bounds(
    start: &FrameBound,
    end: &FrameBound,
    pos: usize,
    len: usize,
) -> Option<(usize, usize)> {
    if len == 0 || pos >= len {
        return None;
    }
    resolve_window_bounds(start, end, pos, len - 1)
}

// ── RANGE ─────────────────────────────────────────────────────────────────────

pub(super) fn range_bounds(
    start: &FrameBound,
    end: &FrameBound,
    pos: usize,
    len: usize,
    order_values: &[Value],
    ascending: bool,
) -> Option<(usize, usize)> {
    if len == 0 || pos >= len {
        return None;
    }
    let current_val = order_values.get(pos).and_then(finite_f64);

    let start_idx =
        range_bound_to_idx(start, pos, len, order_values, current_val, true, ascending)?;
    let end_idx = range_bound_to_idx(end, pos, len, order_values, current_val, false, ascending)?;
    (start_idx <= end_idx).then_some((start_idx, end_idx))
}

#[inline]
fn finite_f64(v: &Value) -> Option<f64> {
    as_f64(v).filter(|x| x.is_finite())
}

fn peer_bound_idx(order_values: &[Value], pos: usize, len: usize, is_start: bool) -> usize {
    let peers = |other: usize| match (order_values.get(other), order_values.get(pos)) {
        (Some(a), Some(b)) => sort_peers(a, b),
        (None, None) => true,
        _ => false,
    };
    if is_start {
        let mut idx = pos;
        while idx > 0 && peers(idx - 1) {
            idx -= 1;
        }
        idx
    } else {
        let mut idx = pos;
        while idx + 1 < len && peers(idx + 1) {
            idx += 1;
        }
        idx
    }
}

fn range_bound_to_idx(
    bound: &FrameBound,
    pos: usize,
    len: usize,
    order_values: &[Value],
    current_val: Option<f64>,
    is_start: bool,
    ascending: bool,
) -> Option<usize> {
    match bound {
        FrameBound::UnboundedPreceding => Some(0),
        FrameBound::UnboundedFollowing => Some(len.saturating_sub(1)),
        FrameBound::CurrentRow => Some(peer_bound_idx(order_values, pos, len, is_start)),
        FrameBound::Preceding(n) | FrameBound::Following(n) => {
            let Some(cv) = current_val else {
                // NULL, non-numeric, NaN, or ±Infinity only peer-matches itself.
                return Some(peer_bound_idx(order_values, pos, len, is_start));
            };
            let offset = *n as f64;
            let is_preceding = matches!(bound, FrameBound::Preceding(_));
            // ASC: Preceding -> cv - offset, Following -> cv + offset.
            // DESC: Preceding -> cv + offset, Following -> cv - offset.
            let threshold = if is_preceding == ascending {
                cv - offset
            } else {
                cv + offset
            };
            let slice = &order_values[..len.min(order_values.len())];
            if is_start {
                slice.iter().position(|v| {
                    finite_f64(v).is_some_and(|fv| {
                        if ascending {
                            fv >= threshold
                        } else {
                            fv <= threshold
                        }
                    })
                })
            } else {
                slice.iter().rposition(|v| {
                    finite_f64(v).is_some_and(|fv| {
                        if ascending {
                            fv <= threshold
                        } else {
                            fv >= threshold
                        }
                    })
                })
            }
        }
    }
}

// ── GROUPS ────────────────────────────────────────────────────────────────────

pub(super) fn groups_bounds(
    start: &FrameBound,
    end: &FrameBound,
    pos: usize,
    len: usize,
    peer_groups: &[usize],
) -> Option<(usize, usize)> {
    if len == 0 || pos >= len || peer_groups.len() < len {
        return None;
    }
    let slice = &peer_groups[..len];
    let current_group = *slice.get(pos)?;
    let max_group = *slice.last()?;

    let (start_group, end_group) = resolve_window_bounds(start, end, current_group, max_group)?;

    // Convert group numbers to row indices.
    let start_idx = slice.iter().position(|&g| g == start_group)?;
    let end_idx = slice.iter().rposition(|&g| g == end_group)?;
    (start_idx <= end_idx).then_some((start_idx, end_idx))
}

// ── Unit tests ────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::window::spec::{FrameBound, WindowFrame};

    fn range_frame(start: FrameBound, end: FrameBound) -> WindowFrame {
        WindowFrame {
            mode: "range".into(),
            start,
            end,
        }
    }

    fn rows_frame(start: FrameBound, end: FrameBound) -> WindowFrame {
        WindowFrame {
            mode: "rows".into(),
            start,
            end,
        }
    }

    fn groups_frame(start: FrameBound, end: FrameBound) -> WindowFrame {
        WindowFrame {
            mode: "groups".into(),
            start,
            end,
        }
    }

    fn num_vals(ns: &[i64]) -> Vec<Value> {
        ns.iter().map(|&n| Value::Integer(n)).collect()
    }

    // ROWS ───────────────────────────────────────────────────────────────────

    #[test]
    fn rows_1_preceding_1_following() {
        let frame = rows_frame(FrameBound::Preceding(1), FrameBound::Following(1));
        assert_eq!(
            evaluate_frame_bounds(&frame, 0, 5, &[], &[], true),
            Some((0, 1))
        );
        assert_eq!(
            evaluate_frame_bounds(&frame, 2, 5, &[], &[], true),
            Some((1, 3))
        );
        assert_eq!(
            evaluate_frame_bounds(&frame, 4, 5, &[], &[], true),
            Some((3, 4))
        );
    }

    #[test]
    fn rows_unbounded_preceding_current() {
        let frame = rows_frame(FrameBound::UnboundedPreceding, FrameBound::CurrentRow);
        assert_eq!(
            evaluate_frame_bounds(&frame, 0, 5, &[], &[], true),
            Some((0, 0))
        );
        assert_eq!(
            evaluate_frame_bounds(&frame, 3, 5, &[], &[], true),
            Some((0, 3))
        );
    }

    #[test]
    fn rows_current_unbounded_following() {
        let frame = rows_frame(FrameBound::CurrentRow, FrameBound::UnboundedFollowing);
        assert_eq!(
            evaluate_frame_bounds(&frame, 0, 5, &[], &[], true),
            Some((0, 4))
        );
        assert_eq!(
            evaluate_frame_bounds(&frame, 4, 5, &[], &[], true),
            Some((4, 4))
        );
    }

    // RANGE ──────────────────────────────────────────────────────────────────

    #[test]
    fn range_unbounded_preceding_current_row_with_ties() {
        // Values: [1, 1, 2, 3] — both pos=0 and pos=1 share value 1.
        let vals = num_vals(&[1, 1, 2, 3]);
        let frame = range_frame(FrameBound::UnboundedPreceding, FrameBound::CurrentRow);
        // pos 0: start=0, end=last peer at val 1 = idx 1
        assert_eq!(
            evaluate_frame_bounds(&frame, 0, 4, &vals, &[], true),
            Some((0, 1))
        );
        // pos 1: same group
        assert_eq!(
            evaluate_frame_bounds(&frame, 1, 4, &vals, &[], true),
            Some((0, 1))
        );
        // pos 2: val 2, no peer
        assert_eq!(
            evaluate_frame_bounds(&frame, 2, 4, &vals, &[], true),
            Some((0, 2))
        );
    }

    #[test]
    fn range_numeric_preceding_following() {
        // Values: [10, 20, 30, 40, 50]
        let vals = num_vals(&[10, 20, 30, 40, 50]);
        // RANGE BETWEEN 10 PRECEDING AND 10 FOLLOWING
        let frame = range_frame(FrameBound::Preceding(10), FrameBound::Following(10));
        // pos=1 (val=20): includes vals in [10, 30] → indices 0..=2
        assert_eq!(
            evaluate_frame_bounds(&frame, 1, 5, &vals, &[], true),
            Some((0, 2))
        );
    }

    #[test]
    fn range_desc_and_same_side_bounds() {
        // ASC: [10, 20, 30, 40, 50]
        let asc_vals = num_vals(&[10, 20, 30, 40, 50]);
        let p_to_p = range_frame(FrameBound::Preceding(20), FrameBound::Preceding(10));
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 0, 5, &asc_vals, &[], true),
            None
        );
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 2, 5, &asc_vals, &[], true),
            Some((0, 1))
        );
        let f_to_f = range_frame(FrameBound::Following(10), FrameBound::Following(20));
        assert_eq!(
            evaluate_frame_bounds(&f_to_f, 1, 5, &asc_vals, &[], true),
            Some((2, 3))
        );
        assert_eq!(
            evaluate_frame_bounds(&f_to_f, 4, 5, &asc_vals, &[], true),
            None
        );

        // DESC: [50, 40, 30, 20, 10]
        let desc_vals = num_vals(&[50, 40, 30, 20, 10]);
        let around = range_frame(FrameBound::Preceding(10), FrameBound::Following(10));
        assert_eq!(
            evaluate_frame_bounds(&around, 0, 5, &desc_vals, &[], false),
            Some((0, 1))
        );
        assert_eq!(
            evaluate_frame_bounds(&around, 2, 5, &desc_vals, &[], false),
            Some((1, 3))
        );
        assert_eq!(
            evaluate_frame_bounds(&around, 4, 5, &desc_vals, &[], false),
            Some((3, 4))
        );

        // DESC Preceding..Preceding: for 20, [40, 30] -> indices 1..=2; for 50, empty.
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 3, 5, &desc_vals, &[], false),
            Some((1, 2))
        );
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 0, 5, &desc_vals, &[], false),
            None
        );

        // DESC Following..Following: for 40, [30, 20] -> indices 2..=3; for 10, empty.
        assert_eq!(
            evaluate_frame_bounds(&f_to_f, 1, 5, &desc_vals, &[], false),
            Some((2, 3))
        );
        assert_eq!(
            evaluate_frame_bounds(&f_to_f, 4, 5, &desc_vals, &[], false),
            None
        );

        // Inverted Following..Following returns None.
        let inverted = range_frame(FrameBound::Following(20), FrameBound::Following(10));
        assert_eq!(
            evaluate_frame_bounds(&inverted, 1, 5, &desc_vals, &[], false),
            None
        );
    }

    #[test]
    fn range_null_and_nan_peers() {
        // ASC with NULLS LAST: [10, 20, +Inf, NaN, NaN, NULL, NULL]
        let asc = vec![
            Value::Integer(10),
            Value::Integer(20),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NAN),
            Value::Float(f64::NAN),
            Value::Null,
            Value::Null,
        ];
        let around = range_frame(FrameBound::Preceding(5), FrameBound::Following(5));
        let p_to_p = range_frame(FrameBound::Preceding(10), FrameBound::Preceding(5));
        assert_eq!(
            evaluate_frame_bounds(&around, 0, asc.len(), &asc, &[], true),
            Some((0, 0))
        );
        // NaN peers match only their NaN peer group.
        assert_eq!(
            evaluate_frame_bounds(&around, 3, asc.len(), &asc, &[], true),
            Some((3, 4))
        );
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 4, asc.len(), &asc, &[], true),
            Some((3, 4))
        );
        // NULL peers match only their NULL peer group.
        assert_eq!(
            evaluate_frame_bounds(&around, 5, asc.len(), &asc, &[], true),
            Some((5, 6))
        );
        assert_eq!(
            evaluate_frame_bounds(&p_to_p, 6, asc.len(), &asc, &[], true),
            Some((5, 6))
        );

        // DESC with NULLS FIRST: [NULL, NULL, NaN, NaN, 20, 10]
        let desc = vec![
            Value::Null,
            Value::Null,
            Value::Float(f64::NAN),
            Value::Float(f64::NAN),
            Value::Integer(20),
            Value::Integer(10),
        ];
        assert_eq!(
            evaluate_frame_bounds(&around, 0, desc.len(), &desc, &[], false),
            Some((0, 1))
        );
        assert_eq!(
            evaluate_frame_bounds(&around, 2, desc.len(), &desc, &[], false),
            Some((2, 3))
        );
        // Finite 20 does not include NULL/NaN rows ahead of it.
        assert_eq!(
            evaluate_frame_bounds(&around, 4, desc.len(), &desc, &[], false),
            Some((4, 4))
        );
    }

    // GROUPS ─────────────────────────────────────────────────────────────────

    #[test]
    fn build_peer_groups_basic() {
        let vals = num_vals(&[1, 1, 2, 3, 3]);
        let pg = build_peer_groups(&vals);
        assert_eq!(pg, vec![0, 0, 1, 2, 2]);
    }

    #[test]
    fn groups_1_preceding_1_following() {
        // Values: [1, 1, 2, 3, 3] → groups [0, 0, 1, 2, 2]
        let vals = num_vals(&[1, 1, 2, 3, 3]);
        let pg = build_peer_groups(&vals);
        let frame = groups_frame(FrameBound::Preceding(1), FrameBound::Following(1));

        // pos=0 (group 0): frame spans groups max(0-1,0)=0 to min(0+1,2)=1
        //   → rows with group 0 or 1 → idx 0..=2
        assert_eq!(
            evaluate_frame_bounds(&frame, 0, 5, &vals, &pg, true),
            Some((0, 2)),
            "pos=0"
        );

        // pos=2 (group 1): frame spans groups 0 to 2 → idx 0..=4
        assert_eq!(
            evaluate_frame_bounds(&frame, 2, 5, &vals, &pg, true),
            Some((0, 4)),
            "pos=2"
        );

        // pos=4 (group 2): frame spans groups 1 to 2 → idx 2..=4
        assert_eq!(
            evaluate_frame_bounds(&frame, 4, 5, &vals, &pg, true),
            Some((2, 4)),
            "pos=4"
        );
    }

    #[test]
    fn inverted_and_u64_max_following_bounds_do_not_overflow() {
        let vals = num_vals(&[1, 1, 2, 3]);
        let pg = build_peer_groups(&vals);

        let inverted_groups = groups_frame(FrameBound::Following(1), FrameBound::CurrentRow);
        assert_eq!(
            evaluate_frame_bounds(&inverted_groups, 0, 4, &vals, &pg, true),
            None
        );

        let rows_u64_max_end = rows_frame(FrameBound::CurrentRow, FrameBound::Following(u64::MAX));
        assert_eq!(
            evaluate_frame_bounds(&rows_u64_max_end, 1, 4, &[], &[], true),
            Some((1, 3))
        );

        let rows_u64_max_both = rows_frame(
            FrameBound::Following(u64::MAX),
            FrameBound::Following(u64::MAX),
        );
        assert_eq!(
            evaluate_frame_bounds(&rows_u64_max_both, 1, 4, &[], &[], true),
            None
        );

        let groups_u64_max_end =
            groups_frame(FrameBound::CurrentRow, FrameBound::Following(u64::MAX));
        assert_eq!(
            evaluate_frame_bounds(&groups_u64_max_end, 2, 4, &vals, &pg, true),
            Some((2, 3))
        );

        let groups_u64_max_both = groups_frame(
            FrameBound::Following(u64::MAX),
            FrameBound::Following(u64::MAX),
        );
        assert_eq!(
            evaluate_frame_bounds(&groups_u64_max_both, 0, 4, &vals, &pg, true),
            None
        );
    }
}
