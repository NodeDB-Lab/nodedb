// SPDX-License-Identifier: BUSL-1.1

use super::*;

/// The scalar group of an empty result holds one empty accumulator per
/// aggregate.
#[test]
fn a_scalar_group_exists_with_no_row() {
    let mut result = GroupedAggResult::new(2);
    result.ensure_scalar_group();
    assert_eq!(result.groups.len(), 1);
    let accums = &result.groups[&GroupKey::default()];
    assert_eq!(accums.len(), 2);
    assert!(accums.iter().all(|accum| accum.count == 0));
}

/// A group that holds rows keeps them.
#[test]
fn a_scalar_group_keeps_its_rows() {
    let mut accum = AggAccum::default();
    accum.feed_int(5);
    let mut result = GroupedAggResult::new(1);
    result.merge_group(GroupKey::default(), &[accum]);
    result.ensure_scalar_group();
    assert_eq!(result.groups.len(), 1);
    assert_eq!(result.groups[&GroupKey::default()][0].count, 1);
}
