// SPDX-License-Identifier: Apache-2.0

//! Choice of the smallest distance.

/// Position of the smallest of `distances`, the first of equal ones. A NaN
/// counts as the largest. `0` when there are none.
pub(crate) fn nearest_index(distances: impl IntoIterator<Item = f32>) -> usize {
    distances
        .into_iter()
        .enumerate()
        .min_by(|(_, a), (_, b)| nodedb_types::numeric_cmp::cmp_f32(*a, *b))
        .map_or(0, |(i, _)| i)
}

#[cfg(test)]
mod tests {
    use super::nearest_index;

    #[test]
    fn a_nan_is_chosen_only_when_all_are_nan() {
        assert_eq!(nearest_index([f32::NAN, f32::INFINITY]), 1);
        assert_eq!(nearest_index([f32::NAN, 3.0, 2.0, 2.0]), 2);
        assert_eq!(nearest_index([f32::NAN, f32::NAN]), 0);
        assert_eq!(nearest_index([]), 0);
    }
}
