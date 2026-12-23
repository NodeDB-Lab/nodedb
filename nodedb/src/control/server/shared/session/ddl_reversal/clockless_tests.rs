// SPDX-License-Identifier: BUSL-1.1

//! Images and reversals of the rows that hold no clock.

use super::{committed_before_image, holds_what_it_left, is_terminal_delete, reverse_create};
use crate::control::catalog_entry::encode;
use crate::control::catalog_entry::incarnation::target::test_rows::{
    clockless_rows, empty_catalog, store, streaming_view,
};

/// Rejects `None` for a stored row, which makes a dropped row look created by
/// the block, and rejects the new definition in place of the old one.
#[test]
fn the_image_of_a_put_and_of_a_delete_is_the_stored_row() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        for entry in [&row.second, &row.delete] {
            assert_eq!(
                committed_before_image(entry, &catalog).expect("read image"),
                None,
                "{} is not stored",
                row.kind
            );
        }
        store(&row.first, &catalog);
        let stored = encode(&row.first).expect("encode");
        for entry in [&row.second, &row.delete] {
            assert_eq!(
                committed_before_image(entry, &catalog).expect("read image"),
                Some(stored.clone()),
                "{}",
                row.kind
            );
        }
    }
}

/// Rejects a delete that names another row than the put wrote.
#[test]
fn a_created_row_reverses_to_its_own_delete() {
    for row in clockless_rows() {
        let reversal = reverse_create(&row.first).expect("reversible");
        assert_eq!(
            encode(&reversal).expect("encode"),
            encode(&row.delete).expect("encode"),
            "{}",
            row.kind
        );
        assert!(is_terminal_delete(&row.delete), "{}", row.kind);
    }
}

/// Rejects `true` for another definition under the same name, and for a row
/// that is present after a delete or absent after a put.
#[test]
fn a_row_matches_only_the_definition_that_was_left() {
    for row in clockless_rows() {
        let (catalog, _dir) = empty_catalog();
        let holds = |entry| holds_what_it_left(entry, &catalog).expect("compare");
        assert!(holds(&row.delete), "{}: absent after a delete", row.kind);
        assert!(!holds(&row.first), "{}: absent after a put", row.kind);
        store(&row.first, &catalog);
        assert!(holds(&row.first), "{}: the same definition", row.kind);
        assert!(!holds(&row.second), "{}: another definition", row.kind);
        assert!(!holds(&row.delete), "{}: present after a delete", row.kind);
    }
}

/// Rejects a silent skip of a streaming view.
#[test]
fn a_streaming_view_has_no_reversal() {
    for entry in streaming_view() {
        assert!(!is_terminal_delete(&entry));
        assert!(reverse_create(&entry).is_err());
    }
}
