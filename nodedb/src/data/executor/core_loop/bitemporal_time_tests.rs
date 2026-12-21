use nodedb_types::OrdinalClock;

use super::{KeyStamps, carried_row_ordinal, raised_above};

fn none(_: &Vec<u8>) -> crate::Result<Option<i64>> {
    Ok(None)
}

/// Two rows of one key at one base take two stamps, the second above the
/// first. A row on another key keeps the base.
#[test]
fn rows_of_one_key_at_one_base_take_rising_stamps() {
    let mut stamps = KeyStamps::default();
    assert_eq!(
        stamps.stamp_row(100, vec![b"a".to_vec()], none).unwrap(),
        100
    );
    assert_eq!(
        stamps.stamp_row(100, vec![b"a".to_vec()], none).unwrap(),
        101
    );
    assert_eq!(
        stamps.stamp_row(100, vec![b"b".to_vec()], none).unwrap(),
        100
    );
    assert_eq!(
        stamps.stamp_row(100, vec![b"a".to_vec()], none).unwrap(),
        102
    );
}

/// A stored version at or above the base raises the row one above it.
/// A stored version below the base leaves the base.
#[test]
fn a_stored_version_above_the_base_raises_the_row() {
    let stored = |key: &Vec<u8>| -> crate::Result<Option<i64>> {
        Ok(match key.as_slice() {
            b"ahead" => Some(500),
            b"behind" => Some(5),
            _ => None,
        })
    };
    let mut stamps = KeyStamps::default();
    assert_eq!(
        stamps
            .stamp_row(100, vec![b"ahead".to_vec()], stored)
            .unwrap(),
        501
    );
    assert_eq!(
        stamps
            .stamp_row(100, vec![b"behind".to_vec()], stored)
            .unwrap(),
        100
    );
    assert_eq!(
        stamps
            .stamp_row(100, vec![b"ahead".to_vec()], stored)
            .unwrap(),
        502
    );
}

/// A row that touches two keys rises above the newer of them, and both
/// keys then hold its stamp. A later row on one key leaves the other
/// key's stamp as it was.
#[test]
fn a_row_on_two_keys_rises_above_both() {
    let stored = |key: &Vec<u8>| -> crate::Result<Option<i64>> {
        Ok((key.as_slice() == b"old").then_some(300))
    };
    let mut stamps = KeyStamps::default();
    let moved = stamps
        .stamp_row(100, vec![b"old".to_vec(), b"new".to_vec()], stored)
        .unwrap();
    assert_eq!(moved, 301);
    assert_eq!(
        stamps
            .stamp_row(100, vec![b"new".to_vec()], stored)
            .unwrap(),
        302
    );
    // `old` still holds 301: the row on `new` did not touch it.
    assert_eq!(
        stamps
            .stamp_row(100, vec![b"old".to_vec()], stored)
            .unwrap(),
        302
    );
}

/// A stamp at or below the newest stored version of its row rises one
/// above it. A stamp above it stays.
#[test]
fn a_stamp_rises_above_the_newest_stored_version() {
    assert_eq!(raised_above(5_000, None), 5_000);
    assert_eq!(raised_above(5_000, Some(4_999)), 5_000);
    assert_eq!(raised_above(5_000, Some(5_000)), 5_001);
    assert_eq!(raised_above(5_000, Some(9_000)), 9_001);
    assert_eq!(raised_above(5_000, Some(i64::MAX)), i64::MAX);
}

/// The rows of one carried insert stamp one consecutive run, so two
/// versions of a key in one batch stay distinct.
#[test]
fn carried_rows_stamp_a_consecutive_run() {
    assert_eq!(carried_row_ordinal(1_000, 0), 1_000);
    assert_eq!(carried_row_ordinal(1_000, 3), 1_003);
    assert_eq!(carried_row_ordinal(i64::MAX - 1, 5), i64::MAX);
}

/// A folded ordinal ahead of the wall clock keeps the next local stamp
/// above it, so a replayed version never sorts after a newer write.
#[test]
fn a_folded_ordinal_keeps_later_stamps_above_it() {
    let clock = OrdinalClock::new();
    let ahead = clock.next_ordinal().saturating_add(1_000_000_000_000);
    clock.update_from_remote(ahead);
    assert!(clock.next_ordinal() > ahead);
}

/// A write that applies a replicated entry stamps the entry's ordinal. A
/// row whose newest stored version sits at or above it takes one above
/// that version, and the raise folds into the clock.
#[test]
fn a_replicated_write_stamps_its_entry_ordinal_raised_above_the_row() {
    use nodedb_types::{StorageKey, Surrogate};

    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::engine::sparse::btree_versioned::VersionedPut;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let ahead = core.hlc.peek().saturating_add(9_000_000_000_000);
    let stored = StorageKey::for_surrogate(Surrogate::new(1));
    let fresh = StorageKey::for_surrogate(Surrogate::new(2));
    core.sparse
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: 1,
            coll: "c",
            doc_id: &stored,
            sys_from: ahead,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: b"v",
        })
        .expect("put version");

    let entry = ahead - 1_000;
    core.apply_scope.replicated_ordinal = Some(entry);
    assert_eq!(core.bitemporal_ordinal(), entry);
    assert_eq!(
        core.row_version_ordinal(0, 1, "c", &fresh)
            .expect("fresh row"),
        entry,
        "a row with no newer version takes the entry's ordinal"
    );
    assert_eq!(
        core.rows_version_ordinal(0, 1, "c", &[fresh, stored])
            .expect("statement"),
        ahead + 1,
        "the statement rises above its rows' newest version"
    );
    core.apply_scope.replicated_ordinal = None;
    assert!(
        core.bitemporal_ordinal() > ahead + 1,
        "the raise folded into the clock"
    );
}

/// A Calvin document write starts at the transaction's ordinal and rises
/// per key: a key whose stored version sits above the ordinal takes a
/// version that sorts after it, a fresh key keeps the ordinal, and a
/// second write of a key the transaction already wrote sorts after that
/// version. Every stamp folds into the clock.
#[test]
fn a_calvin_document_write_sorts_after_a_stored_version_above_its_ordinal() {
    use nodedb_types::{StorageKey, Surrogate};

    use crate::data::executor::core_loop::CoreLoop;
    use crate::data::executor::core_loop::tests::make_core_with_dir;
    use crate::engine::sparse::btree_versioned::VersionedPut;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let ahead = core.hlc.peek().saturating_add(9_000_000_000_000);
    let stored = StorageKey::for_surrogate(Surrogate::new(1));
    let fresh = StorageKey::for_surrogate(Surrogate::new(2));
    let put = |core: &CoreLoop, key: &StorageKey, sys_from: i64| {
        core.sparse
            .versioned_put(VersionedPut {
                database_id: 0,
                tenant: 1,
                coll: "c",
                doc_id: key,
                sys_from,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: b"v",
            })
            .expect("put version");
    };
    put(&core, &stored, ahead);

    let txn = ahead - 1_000;
    core.apply_scope.calvin_txn_ordinal = Some(txn);
    let raised = core
        .row_version_ordinal(0, 1, "c", &stored)
        .expect("stored row");
    assert_eq!(raised, ahead + 1, "the version sorts after the stored one");
    let first = core
        .row_version_ordinal(0, 1, "c", &fresh)
        .expect("fresh row");
    assert_eq!(first, txn, "a key with no newer version keeps the ordinal");
    put(&core, &fresh, first);
    assert_eq!(
        core.row_version_ordinal(0, 1, "c", &fresh)
            .expect("second write"),
        txn + 1,
        "a second write of the key sorts after the first"
    );
    core.apply_scope.calvin_txn_ordinal = None;
    assert!(
        core.bitemporal_ordinal() > ahead + 1,
        "the raise folded into the clock"
    );
}

/// Two stamps in the same millisecond stay distinct and ordered, which a
/// millisecond stamp cannot keep.
#[test]
fn stamps_are_strictly_increasing() {
    let clock = OrdinalClock::new();
    let a = clock.next_ordinal();
    let b = clock.next_ordinal();
    assert!(a < b);
}
