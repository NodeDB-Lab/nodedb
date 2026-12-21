use nodedb_types::{StorageKey, Surrogate};

use super::super::value::VersionedPut;
use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("s.redb")).unwrap();
    (engine, dir)
}

#[test]
fn exported_versions_install_verbatim_on_another_engine() {
    let (source, _source_dir) = open_temp();
    let key = StorageKey::for_surrogate(Surrogate::new(7));
    for (sys, body) in [(100, b"v1".as_slice()), (200, b"v2".as_slice())] {
        source
            .versioned_put(VersionedPut {
                database_id: 0,
                tenant: 3,
                coll: "ledger",
                doc_id: &key,
                sys_from: sys,
                valid_from_ms: 0,
                valid_until_ms: i64::MAX,
                body,
            })
            .unwrap();
    }
    source
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: 4,
            coll: "ledger",
            doc_id: &key,
            sys_from: 100,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
            body: b"other tenant",
        })
        .unwrap();

    let exported = source.scan_versioned_documents_for_tenant(0, 3).unwrap();
    assert_eq!(exported.len(), 2, "only tenant 3's versions export");

    let (target, _target_dir) = open_temp();
    for (key, value) in &exported {
        target.put_versioned_document_raw(key, value).unwrap();
    }
    assert_eq!(
        target
            .versioned_get_as_of(0, 3, "ledger", &key, Some(150), None)
            .unwrap()
            .as_deref(),
        Some(b"v1".as_slice())
    );
    assert_eq!(
        target
            .versioned_get_current(0, 3, "ledger", &key)
            .unwrap()
            .as_deref(),
        Some(b"v2".as_slice())
    );
    assert_eq!(
        target.document_history_bytes(0, 3).unwrap(),
        source.document_history_bytes(0, 3).unwrap(),
        "the installed versions count the bytes they hold"
    );
    assert_eq!(target.document_history_bytes(0, 4).unwrap(), 0);
}
