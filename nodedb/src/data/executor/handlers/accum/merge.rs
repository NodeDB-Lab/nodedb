// SPDX-License-Identifier: BUSL-1.1

//! `merge_from` implementations for `AggAccum` and `GroupState`.

use super::state::{AggAccum, GroupState};

impl AggAccum {
    /// Merge a partial accumulator `other` into `self` (used by tests).
    #[cfg(test)]
    pub(crate) fn merge_from(&mut self, other: AggAccum) {
        merge_accum(self, other);
    }
}

/// Merge the partial accumulator `other` (from a spilled run) into `dst`.
///
/// Both `dst` and `other` must be the same variant — they always come from
/// the same aggregate-spec position in the same query.  A variant mismatch
/// is an internal programming error and will panic via `unreachable!`.
pub(super) fn merge_accum(dst: &mut AggAccum, other: AggAccum) {
    match (dst, other) {
        (AggAccum::Count { n: a }, AggAccum::Count { n: b }) => {
            *a += b;
        }
        (AggAccum::SumAvg { sum: a }, AggAccum::SumAvg { sum: b }) => {
            // Integer parts add exactly; float parts add compensated.
            a.merge(&b);
        }
        (AggAccum::SumAvgDistinct { seen: a }, AggAccum::SumAvgDistinct { seen: b }) => {
            // Union the deduped value maps; the first-seen number wins (all
            // instances of the same key carry the same value, so the choice
            // is immaterial). The sum is re-derived at finalize.
            for (key, value) in b {
                a.entry(key).or_insert(value);
            }
        }
        (AggAccum::Min { best: a }, AggAccum::Min { best: b }) => merge_extremum(a, b, false),
        (AggAccum::Max { best: a }, AggAccum::Max { best: b }) => merge_extremum(a, b, true),
        (AggAccum::CountDistinct { seen: a }, AggAccum::CountDistinct { seen: b }) => {
            a.extend(b);
        }
        (AggAccum::Welford { moments: a }, AggAccum::Welford { moments: b }) => {
            *a = a.merge(b);
        }
        (AggAccum::Hll { hll: a }, AggAccum::Hll { hll: b }) => {
            a.merge(&b);
        }
        (AggAccum::TDigest { digest: a, .. }, AggAccum::TDigest { digest: b, .. }) => {
            a.merge(&b);
        }
        (AggAccum::TopK { ss: a, .. }, AggAccum::TopK { ss: b, .. }) => {
            a.merge(&b);
        }
        (AggAccum::ArrayAgg { values: a }, AggAccum::ArrayAgg { values: b }) => {
            a.extend(b);
        }
        (
            AggAccum::ArrayAggDistinct {
                seen: sa,
                values: va,
            },
            AggAccum::ArrayAggDistinct {
                seen: _,
                values: vb,
            },
        ) => {
            // Each value travels with its own key, so a merge dedups on the
            // same bytes the feed did.
            for (bytes_key, value) in vb {
                if !sa.contains(&bytes_key) {
                    sa.insert(bytes_key.clone());
                    va.push((bytes_key, value));
                }
            }
        }
        (
            AggAccum::PercentileCont { values: a, .. },
            AggAccum::PercentileCont { values: b, .. },
        ) => {
            a.extend(b);
        }
        (AggAccum::StringAgg { parts: a }, AggAccum::StringAgg { parts: b }) => {
            a.extend(b);
        }
        _ => {
            // Invariant: same query → same aggregate-spec position → same variant.
            unreachable!(
                "AggAccum::merge_from: variant mismatch — \
                 both operands must be the same variant (same aggregate spec, same query)"
            );
        }
    }
}

/// Merge a partial MIN (`want_max` false) or MAX (`want_max` true) extreme
/// into `dst`. Exact comparison. NaN sorts above every number, as in
/// PostgreSQL: it wins MAX and loses MIN.
fn merge_extremum(
    dst: &mut Option<nodedb_types::Value>,
    other: Option<nodedb_types::Value>,
    want_max: bool,
) {
    if let Some(candidate) = other
        && nodedb_query::window::extremum::value_replaces(&candidate, dst.as_ref(), want_max)
    {
        *dst = Some(candidate);
    }
}

/// Merge all accumulators from `other` into `dst` element-wise.
pub(super) fn merge_group_state(dst: &mut GroupState, other: GroupState) {
    assert_eq!(
        dst.accums.len(),
        other.accums.len(),
        "GroupState::merge_from: accum count mismatch — \
         both GroupState values must come from the same aggregate spec list"
    );
    for (a, b) in dst.accums.iter_mut().zip(other.accums) {
        merge_accum(a, b);
    }
}

/// Round-trip tests: feed → finalize, and feed → split → merge → finalize.
#[cfg(test)]
#[path = "merge_tests.rs"]
mod tests;
