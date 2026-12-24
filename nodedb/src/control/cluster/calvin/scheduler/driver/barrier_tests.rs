use nodedb_types::QualifiedCollection;

use super::*;

fn row() -> PassiveReadKeyId {
    PassiveReadKeyId::kv(
        QualifiedCollection::from_stored(nodedb_types::DatabaseId::DEFAULT, "items".to_owned())
            .expect("bare name"),
        b"alice:sword".to_vec(),
    )
}

fn spec(expected: Option<&[u8]>) -> DependentReadSpec {
    DependentReadSpec {
        passive_reads: BTreeMap::new(),
        expected: BTreeMap::from([(row(), expected.map(<[u8]>::to_vec))]),
    }
}

#[test]
fn matching_bytes_report_no_drift() {
    let injected = BTreeMap::from([(row(), Value::Bytes(b"v1".to_vec()))]);
    assert_eq!(expected_reads_drift(&spec(Some(b"v1")), &injected), None);
}

#[test]
fn changed_bytes_report_drift() {
    let injected = BTreeMap::from([(row(), Value::Bytes(b"v2".to_vec()))]);
    assert!(expected_reads_drift(&spec(Some(b"v1")), &injected).is_some());
}

#[test]
fn a_row_gone_since_the_read_reports_drift() {
    let injected = BTreeMap::from([(row(), Value::Null)]);
    assert!(expected_reads_drift(&spec(Some(b"v1")), &injected).is_some());
}

#[test]
fn an_absent_row_still_absent_reports_no_drift() {
    let injected = BTreeMap::from([(row(), Value::Null)]);
    assert_eq!(expected_reads_drift(&spec(None), &injected), None);
}

#[test]
fn a_row_no_passive_returned_reports_drift() {
    assert!(expected_reads_drift(&spec(Some(b"v1")), &BTreeMap::new()).is_some());
}

/// An expiry changed between the coordinator's read and the passive read is
/// drift, although the row's bytes are the same.
#[test]
fn a_changed_expiry_with_unchanged_bytes_reports_drift() {
    let expiry_row = PassiveReadKeyId::kv_expiry(
        QualifiedCollection::from_stored(nodedb_types::DatabaseId::DEFAULT, "items".to_owned())
            .expect("bare name"),
        b"alice:sword".to_vec(),
    );
    let spec = DependentReadSpec {
        passive_reads: BTreeMap::new(),
        expected: BTreeMap::from([
            (row(), Some(b"v1".to_vec())),
            (expiry_row.clone(), Some(5_000u64.to_le_bytes().to_vec())),
        ]),
    };
    let injected = BTreeMap::from([
        (row(), Value::Bytes(b"v1".to_vec())),
        (expiry_row, Value::Bytes(9_000u64.to_le_bytes().to_vec())),
    ]);
    assert!(expected_reads_drift(&spec, &injected).is_some());
}
