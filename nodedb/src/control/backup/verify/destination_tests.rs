use nodedb_types::backup_envelope::VerifiedPart;

use super::*;
use crate::control::backup::verify::expect::expect_rows;
use crate::control::backup::verify::walk::Shapes;

const TENANT: u64 = 7;

fn kv_snapshot(db: u64, rows: &[(&str, &str, u64)]) -> TenantDataSnapshot {
    let rows: Vec<crate::engine::kv::hash_table::KvSnapshotRow> = rows
        .iter()
        .zip(1u32..)
        .map(
            |((k, v, at), surrogate)| crate::engine::kv::hash_table::KvSnapshotRow {
                key: k.as_bytes().to_vec(),
                value: v.as_bytes().to_vec(),
                expire_at_ms: *at,
                surrogate,
                sys_from: 100,
            },
        )
        .collect();
    let table = crate::engine::kv::hash_table::KvSnapshotTable {
        rows,
        history: Vec::new(),
    };
    TenantDataSnapshot {
        kv_tables: vec![(
            format!("{db}:{TENANT}:sessions"),
            zerompk::to_msgpack_vec(&table).expect("encode"),
        )],
        ..Default::default()
    }
}

fn scope() -> Scope<'static> {
    Scope {
        tenant_id: TENANT,
        database_id: DatabaseId::DEFAULT,
        kek: None,
        cut: i64::MAX,
    }
}

/// The envelope-side expectation of `snap`.
fn expect(snap: &TenantDataSnapshot) -> DatabaseExpectation {
    let (shapes, binds) = (Shapes::new(), BindIndex::default());
    let walk = Walk {
        tenant_id: TENANT,
        database_id: DatabaseId::DEFAULT,
        shapes: &shapes,
        binds: &binds,
        kek: None,
    };
    DatabaseExpectation {
        shapes: Shapes::new(),
        rows: expect_rows(&walk, snap).expect("walk"),
    }
}

fn check(expected: DatabaseExpectation, found: &TenantDataSnapshot, cutoff: u64) -> Compared {
    compare_destination(scope(), expected, found, cutoff).expect("compare")
}

#[test]
fn a_faithful_destination_verifies() {
    let backup = kv_snapshot(0, &[("a", "1", 0), ("b", "2", 0)]);
    let dest = kv_snapshot(0, &[("b", "2", 0), ("a", "1", 0)]);
    let compared = check(expect(&backup), &dest, 1_000);
    assert!(compared.mismatches.is_empty());
    assert_eq!(
        compared.verified,
        Verified {
            collections: 1,
            rows: 2,
            per_collection: BTreeMap::from([((0, "sessions".to_string()), 2)]),
        }
    );
}

#[test]
fn a_deleted_row_fails_and_names_the_collection() {
    let backup = kv_snapshot(0, &[("a", "1", 0), ("b", "2", 0)]);
    let dest = kv_snapshot(0, &[("a", "1", 0)]);
    let compared = check(expect(&backup), &dest, 1_000);
    assert_eq!(compared.mismatches.len(), 1);
    let mismatch = &compared.mismatches[0];
    assert_eq!(mismatch.collection, "sessions");
    assert_eq!(mismatch.part, VerifiedPart::KeyValue);
    assert_eq!((mismatch.expected.count, mismatch.found.count), (2, 1));
}

#[test]
fn a_changed_value_fails() {
    let backup = kv_snapshot(0, &[("a", "1", 0)]);
    let dest = kv_snapshot(0, &[("a", "2", 0)]);
    assert_eq!(check(expect(&backup), &dest, 1_000).mismatches.len(), 1);
}

#[test]
fn a_row_under_another_key_is_not_the_restores() {
    let backup = kv_snapshot(0, &[("a", "1", 0)]);
    let dest = kv_snapshot(0, &[("a", "1", 0), ("older", "x", 0)]);
    assert!(check(expect(&backup), &dest, 1_000).mismatches.is_empty());
}

#[test]
fn an_expired_row_counts_on_neither_side() {
    let backup = kv_snapshot(0, &[("a", "1", 0), ("gone", "x", 500)]);
    let dest = kv_snapshot(0, &[("a", "1", 0)]);
    assert!(check(expect(&backup), &dest, 1_000).mismatches.is_empty());
    // Before the deadline the row must be there.
    let compared = check(expect(&backup), &dest, 100);
    assert_eq!(compared.mismatches.len(), 1);
}

/// The `sessions` table with key `a`: its live row `(value, sys_from)`,
/// if any, and its ended versions `(sys_from, sys_to, value)`.
fn kv_key(live: Option<(&str, i64)>, ended: &[(i64, i64, &str)]) -> TenantDataSnapshot {
    let rows = live
        .map(
            |(value, sys_from)| crate::engine::kv::hash_table::KvSnapshotRow {
                key: b"a".to_vec(),
                value: value.as_bytes().to_vec(),
                expire_at_ms: 0,
                surrogate: 1,
                sys_from,
            },
        )
        .into_iter()
        .collect();
    let versions: Vec<_> = ended
        .iter()
        .map(
            |(sys_from, sys_to, value)| crate::engine::kv::hash_table::KvSnapshotVersion {
                sys_from: *sys_from,
                sys_to: *sys_to,
                value: value.as_bytes().to_vec(),
                expire_at_ms: 0,
                surrogate: 1,
            },
        )
        .collect();
    let history = if versions.is_empty() {
        Vec::new()
    } else {
        vec![crate::engine::kv::hash_table::KvSnapshotKeyHistory {
            key: b"a".to_vec(),
            versions,
        }]
    };
    let table = crate::engine::kv::hash_table::KvSnapshotTable { rows, history };
    TenantDataSnapshot {
        kv_tables: vec![(
            format!("0:{TENANT}:sessions"),
            zerompk::to_msgpack_vec(&table).expect("encode"),
        )],
        ..Default::default()
    }
}

/// Every backed-up version must sit at its own ordinal: a destination
/// that holds the live value at another ordinal, or lost a version,
/// fails.
#[test]
fn kv_ordinals_and_history_verify() {
    let backup = kv_key(Some(("1", 200)), &[(100, 200, "0")]);
    let compared = check(expect(&backup), &backup, 1_000);
    assert!(compared.mismatches.is_empty());
    assert_eq!(
        compared.verified.rows, 2,
        "the live row and its ended version"
    );
    assert_eq!(
        check(
            expect(&backup),
            &kv_key(Some(("1", 300)), &[(100, 300, "0")]),
            1_000
        )
        .mismatches
        .len(),
        1,
        "a live row at another ordinal fails"
    );
    assert_eq!(
        check(
            expect(&backup),
            &kv_key(Some(("1", 200)), &[(90, 200, "0")]),
            1_000
        )
        .mismatches
        .len(),
        1,
        "an ended version at another ordinal fails"
    );
}

/// A destination that wrote the key after the backup keeps that history.
/// It verifies once the backup's value is current again, and fails while
/// the later value is current.
#[test]
fn kv_later_history_verifies_only_under_the_backups_state() {
    let backup = kv_key(Some(("1", 200)), &[(100, 200, "0")]);
    let reasserted = kv_key(
        Some(("1", 400)),
        &[(100, 200, "0"), (200, 300, "1"), (300, 400, "x")],
    );
    assert!(
        check(expect(&backup), &reasserted, 1_000)
            .mismatches
            .is_empty()
    );
    let later = kv_key(Some(("x", 300)), &[(100, 200, "0"), (200, 300, "1")]);
    assert_eq!(check(expect(&backup), &later, 1_000).mismatches.len(), 1);
    let deleted = kv_key(None, &[(100, 200, "0"), (200, 300, "1")]);
    assert_eq!(
        check(expect(&backup), &deleted, 1_000).mismatches.len(),
        1,
        "a key deleted after the backup fails"
    );
}

/// `snap` holding the versions of document row `alice` of `people`:
/// `(sys_from, body)`, a `None` body for a tombstone.
fn doc_versions(versions: &[(i64, Option<&str>)]) -> TenantDataSnapshot {
    use crate::engine::sparse::btree_versioned::{TAG_LIVE, TAG_TOMBSTONE, encode_value};
    let documents_versioned = versions
        .iter()
        .map(|(sys, city)| {
            let value = match city {
                Some(city) => {
                    let body = nodedb_types::Value::Object(std::collections::HashMap::from([(
                        "city".to_string(),
                        nodedb_types::Value::String((*city).into()),
                    )]));
                    let body = nodedb_types::value_to_msgpack(&body).expect("encode");
                    encode_value(TAG_LIVE, i64::MIN, i64::MAX, &body)
                }
                None => encode_value(TAG_TOMBSTONE, 0, 0, &[]),
            };
            (format!("0:{TENANT}:people:0000002a\x00{sys:020}"), value)
        })
        .collect();
    TenantDataSnapshot {
        documents_versioned,
        surrogate_pk: vec![crate::types::SurrogateBindEntry {
            database_id: 0,
            tenant_id: TENANT,
            collection: "people".into(),
            surrogate: 0x2a,
            pk: b"alice".to_vec(),
        }],
        ..Default::default()
    }
}

/// The destination truncated the row after the backup. It verifies once
/// the backed-up body is current again above the tombstone, and fails
/// while the tombstone is current.
#[test]
fn a_document_truncated_after_the_backup_verifies_only_when_current_again() {
    let backup = doc_versions(&[(100, Some("paris"))]);
    let truncated = doc_versions(&[(100, Some("paris")), (200, None)]);
    let restored = doc_versions(&[(100, Some("paris")), (200, None), (300, Some("paris"))]);
    let expected = || DatabaseExpectation {
        shapes: Shapes::new(),
        rows: expect_rows(
            &Walk {
                tenant_id: TENANT,
                database_id: DatabaseId::DEFAULT,
                shapes: &Shapes::new(),
                binds: &BindIndex::new([("people", 0x2a, &b"alice"[..])]),
                kek: None,
            },
            &backup,
        )
        .expect("walk"),
    };
    assert!(check(expected(), &restored, 1_000).mismatches.is_empty());
    let compared = check(expected(), &truncated, 1_000);
    assert_eq!(compared.mismatches.len(), 1);
    assert_eq!(compared.mismatches[0].part, VerifiedPart::Documents);
}

/// `snap` holding the versions of cell `x = 1` of array `grid`:
/// `(system_from_ms, value)`, a `None` value for a tombstone.
fn array_versions(versions: &[(i64, Option<i64>)]) -> TenantDataSnapshot {
    use nodedb_array::tile::cell_payload::CellPayload;
    use nodedb_array::types::cell_value::value::CellValue;
    use nodedb_array::types::coord::value::CoordValue;
    let cells: Vec<crate::engine::array::export::ArrayCellVersion> = versions
        .iter()
        .map(
            |(sys, value)| crate::engine::array::export::ArrayCellVersion {
                coord: vec![CoordValue::Int64(1)],
                system_from_ms: *sys,
                payload: value.map(|v| CellPayload {
                    valid_from_ms: 0,
                    valid_until_ms: nodedb_types::OPEN_UPPER,
                    attrs: vec![CellValue::Int64(v)],
                    surrogate: nodedb_types::Surrogate::new(5),
                }),
                erased: false,
                placement: 0,
            },
        )
        .collect();
    TenantDataSnapshot {
        arrays: vec![crate::types::ArrayCellsBlob {
            database_id: 0,
            tenant_id: TENANT,
            array: "grid".into(),
            vshard: 0,
            cells: zerompk::to_msgpack_vec(&cells).expect("encode"),
        }],
        ..Default::default()
    }
}

/// The destination deleted the cell after the backup. It verifies once
/// the backed-up value is current again above the tombstone, and fails
/// while the tombstone is current or a backed-up version is gone.
#[test]
fn an_array_cell_deleted_after_the_backup_verifies_only_when_current_again() {
    let backup = array_versions(&[(100, Some(7))]);
    let restored = array_versions(&[(100, Some(7)), (200, None), (300, Some(7))]);
    assert!(
        check(expect(&backup), &restored, 1_000)
            .mismatches
            .is_empty()
    );
    let deleted = array_versions(&[(100, Some(7)), (200, None)]);
    let compared = check(expect(&backup), &deleted, 1_000);
    assert_eq!(compared.mismatches.len(), 1);
    assert_eq!(compared.mismatches[0].part, VerifiedPart::Array);
    let changed = array_versions(&[(100, Some(7)), (200, Some(8))]);
    assert_eq!(check(expect(&backup), &changed, 1_000).mismatches.len(), 1);
    let moved = array_versions(&[(150, Some(7))]);
    assert_eq!(
        check(expect(&backup), &moved, 1_000).mismatches.len(),
        1,
        "a version at another stamp fails"
    );
}

fn check_at(expected: DatabaseExpectation, found: &TenantDataSnapshot, cut: i64) -> Compared {
    let scope = Scope { cut, ..scope() };
    compare_destination(scope, expected, found, 1_000).expect("compare")
}

/// A key the destination wrote above the RESTORE's cut is not checked:
/// the write followed the RESTORE.
#[test]
fn a_write_above_the_cut_is_no_mismatch() {
    let backup = kv_key(Some(("1", 200)), &[(100, 200, "0")]);
    let after = kv_key(Some(("9", 5_000)), &[(100, 200, "0"), (200, 5_000, "1")]);
    assert!(
        check_at(expect(&backup), &after, 3_000)
            .mismatches
            .is_empty()
    );
    // With no cut the same destination fails: its state is not the
    // backup's.
    assert!(
        !check_at(expect(&backup), &after, i64::MAX)
            .mismatches
            .is_empty()
    );
}

/// A key whose own newest version is at or below the cut keeps the
/// backup's state, and every backed-up version above that version.
#[test]
fn a_key_below_the_cut_is_checked() {
    let backup = kv_key(Some(("1", 200)), &[(100, 200, "0")]);
    // The destination's own version at 150 sits below the backed-up
    // version at 200, which the RESTORE installed: it must be there.
    let restored = kv_key(Some(("1", 200)), &[(100, 150, "0"), (150, 200, "x")]);
    assert!(
        check_at(expect(&backup), &restored, 3_000)
            .mismatches
            .is_empty()
    );
    let lost = kv_key(Some(("x", 150)), &[(100, 150, "0")]);
    assert!(
        !check_at(expect(&backup), &lost, 3_000)
            .mismatches
            .is_empty()
    );
}
