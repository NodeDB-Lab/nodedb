// SPDX-License-Identifier: BUSL-1.1

use super::super::test_rows::{clockless_rows, empty_catalog, store, streaming_view};
use super::super::{Incarnation, RowKey};
use super::{RowChange, delete_key, last_change, written_row};

/// Rejects a key built from the wrong field, such as the policy label instead
/// of the role: the put and the delete then name two rows.
#[test]
fn a_put_and_its_delete_name_the_same_row() {
    let expected = [
        RowKey::RlsPolicy(7, "3/orders", "x"),
        RowKey::RedactionPolicy(7, "3/orders", "x"),
        RowKey::Schedule(3, 7, "x"),
        RowKey::AlertRule(3, 7, "x"),
    ];
    for (row, expected) in clockless_rows().iter().zip(expected) {
        assert_eq!(
            written_row(&row.first),
            Some((expected, Incarnation::CLOCKLESS)),
            "put of {}",
            row.kind
        );
        assert_eq!(written_row(&row.delete), None, "{}", row.kind);
        assert_eq!(
            delete_key(&row.delete),
            Some(expected),
            "delete of {}",
            row.kind
        );
        assert_eq!(delete_key(&row.first), None, "{}", row.kind);
        assert_eq!(expected.name(), "x");
        assert!(!expected.carries_clock(), "{}", row.kind);
    }
}

/// Rejects `Written` after `CREATE x; DROP x`, and `Deleted` after
/// `DROP x; CREATE x`.
#[test]
fn the_last_entry_of_a_block_decides_the_row() {
    for row in clockless_rows() {
        let key = delete_key(&row.delete).expect("keyed delete");
        assert_eq!(
            last_change([&row.first, &row.delete], &key),
            Some(RowChange::Deleted),
            "{}",
            row.kind
        );
        assert_eq!(
            last_change([&row.delete, &row.second], &key),
            Some(RowChange::Written(Incarnation::CLOCKLESS)),
            "{}",
            row.kind
        );
    }
}

/// Rejects a read that finds a row of another database, tenant or name, and
/// one that misses the stored row.
#[test]
fn a_key_reads_its_own_committed_row_only() {
    let (catalog, _dir) = empty_catalog();
    for row in clockless_rows() {
        let key = delete_key(&row.delete).expect("keyed delete");
        assert_eq!(key.read(&catalog).expect("read"), None, "{}", row.kind);
        store(&row.first, &catalog);
        assert_eq!(
            key.read(&catalog).expect("read"),
            Some(Incarnation::CLOCKLESS),
            "{}",
            row.kind
        );
    }
    for other in [
        RowKey::RlsPolicy(8, "3/orders", "x"),
        RowKey::RlsPolicy(7, "orders", "x"),
        RowKey::RedactionPolicy(7, "3/orders", "label"),
        RowKey::Schedule(0, 7, "x"),
        RowKey::Schedule(3, 8, "x"),
        RowKey::AlertRule(0, 7, "x"),
        RowKey::AlertRule(3, 7, "y"),
    ] {
        assert_eq!(other.read(&catalog).expect("read"), None, "{other:?}");
    }
}

/// Rejects a key for a streaming view. Its definition alone does not restore
/// it, so compensation reports it instead of restoring part of it.
#[test]
fn a_streaming_view_has_no_key() {
    for entry in streaming_view() {
        assert_eq!(written_row(&entry), None);
        assert_eq!(delete_key(&entry), None);
    }
}
