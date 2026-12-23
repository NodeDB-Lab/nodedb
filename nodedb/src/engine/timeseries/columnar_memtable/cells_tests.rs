// SPDX-License-Identifier: BUSL-1.1

use super::Cells;

fn cells(input: &[Option<i64>]) -> Cells<i64> {
    let mut out = Cells::default();
    for cell in input {
        out.push(*cell);
    }
    out
}

/// Rejects a stored 0 that reads as NULL, and a NULL that reads as 0.
/// Mutation: `push` ignores `cell.is_some()` and pushes `true`.
#[test]
fn a_stored_zero_is_not_null_and_a_null_is_not_zero() {
    let c = cells(&[Some(0), None, Some(7)]);
    assert_eq!(c.get(0), Some(Some(0)));
    assert_eq!(c.get(1), Some(None));
    assert_eq!(c.get(2), Some(Some(7)));
    assert_eq!(c.get(3), None);
}

/// Rejects a stored NaN that reads as NULL.
/// Mutation: `get` treats a value unequal to itself as NULL.
#[test]
fn a_stored_nan_is_a_value() {
    let c = Cells::from(vec![f64::NAN]);
    assert!(c.get(0).flatten().is_some_and(f64::is_nan));
}

/// Rejects validity shifted against the values after each row edit.
/// Mutation: drop the validity half of `drop_front`, `truncate`, `pop`,
/// `append` or `pick`.
#[test]
fn every_row_edit_moves_validity_with_the_values() {
    let mut c = cells(&[None, Some(1), Some(2), None]);
    c.drop_front(1);
    assert_eq!(c.iter().collect::<Vec<_>>(), [Some(1), Some(2), None]);
    assert_eq!(
        c.pick(&[2, 0]).map(|p| p.iter().collect::<Vec<_>>()),
        Some(vec![None, Some(1)])
    );
    assert!(c.pick(&[3]).is_none());
    c.pop();
    c.push(None);
    c.truncate(3);
    assert_eq!(c.iter().collect::<Vec<_>>(), [Some(1), Some(2), None]);
    c.append(&Cells::from(vec![5]));
    c.append(&Cells::nulls(1));
    assert_eq!(
        c.iter().collect::<Vec<_>>(),
        [Some(1), Some(2), None, Some(5), None]
    );
}

/// Rejects a NULL lost when cells with no NULL append cells that hold one.
/// Mutation: `append` copies validity only when `self.valid` is set.
#[test]
fn appending_nulls_to_present_cells_keeps_both() {
    let mut c = Cells::from(vec![1, 2]);
    c.append(&cells(&[None, Some(3)]));
    assert_eq!(
        c.iter().collect::<Vec<_>>(),
        [Some(1), Some(2), None, Some(3)]
    );
}

/// Rejects a validity slice of another length.
/// Mutation: `from_parts` drops its length check.
#[test]
fn parts_of_different_lengths_are_refused() {
    assert!(Cells::from_parts(vec![1, 2], Some(vec![true])).is_none());
}
