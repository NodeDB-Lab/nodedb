use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use crate::engine::sparse::btree_versioned::VersionedPut;
use crate::types::{DatabaseId, TxnId};
use nodedb_types::Surrogate;

const TID: u64 = 1;
const COLL: &str = "tree";

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(Surrogate::new(surrogate))
}

fn put(core: &CoreLoop, surrogate: u32, name: &str, sys_from: i64) {
    let body = doc_format::encode_to_msgpack(&serde_json::json!({ "name": name }));
    core.sparse
        .versioned_put(VersionedPut {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant: TID,
            coll: COLL,
            doc_id: &key(surrogate),
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &body,
        })
        .expect("seed version");
}

fn names(rows: &[(StorageKey, Vec<u8>)]) -> Vec<String> {
    rows.iter()
        .map(|(_, body)| {
            doc_format::decode_document(body)
                .expect("row decodes")
                .get("name")
                .and_then(|v| v.as_str())
                .expect("row carries a name")
                .to_string()
        })
        .collect()
}

/// A block's read sees the rows at its snapshot plus its staged rows,
/// never a commit after the snapshot.
#[test]
fn a_snapshot_read_sees_its_cut_and_its_staged_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    put(&core, 1, "root", 100);
    // A concurrent commit after the snapshot at 150.
    put(&core, 1, "renamed", 200);
    put(&core, 2, "late", 200);

    let txn_id = TxnId::new(9);
    let staged = doc_format::encode_to_msgpack(&serde_json::json!({ "name": "staged" }));
    core.txn_overlay_mut(txn_id)
        .insert_put(
            (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
            3,
            &key(3).to_identity(),
            staged,
        )
        .unwrap();
    let mut task = make_default_task();
    task.request.txn_id = Some(txn_id);

    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 150,
        cut_marker: 0,
    };
    let rows = core
        .scoped_collection_rows(
            &task,
            ScopedRowsRead {
                tid: TID,
                collection: COLL,
                system_time: &snapshot,
                budget_bytes: 0,
            },
        )
        .expect("snapshot read");
    assert_eq!(names(&rows), vec!["root", "staged"]);

    let pinned = SystemTimeScope::Pinned {
        ordinal: 150,
        cut_marker: 0,
    };
    let rows = core
        .scoped_collection_rows(
            &task,
            ScopedRowsRead {
                tid: TID,
                collection: COLL,
                system_time: &pinned,
                budget_bytes: 0,
            },
        )
        .expect("pinned read");
    assert_eq!(names(&rows), vec!["root"], "a pinned read merges nothing");
}

/// Many rows far under 16 bytes each: the read keeps them all within the
/// budget and fails one byte under it, never answering a prefix.
#[test]
fn a_read_of_tiny_rows_keeps_all_or_fails() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _req, _resp) = make_core_with_dir(dir.path());
    let rows = 3000u32;
    for surrogate in 1..=rows {
        put(&core, surrogate, "", 100);
    }
    let task = make_default_task();
    let read = |budget_bytes: usize| {
        core.scoped_collection_rows(
            &task,
            ScopedRowsRead {
                tid: TID,
                collection: COLL,
                system_time: &SystemTimeScope::Current,
                budget_bytes,
            },
        )
    };
    let all = read(0).expect("unbounded read");
    assert_eq!(all.len(), rows as usize);
    let charged: usize = all.iter().map(|(_, body)| body.len() + KEY_BYTES).sum();
    assert!(charged / all.len() < 16, "rows average under 16 bytes");

    let within = read(charged).expect("a read at the budget");
    assert_eq!(within.len(), rows as usize, "every row comes back");

    let over = read(charged - 1);
    assert!(
        matches!(
            over,
            Err(crate::Error::DataPlane(ErrorCode::ResourcesExhausted))
        ),
        "a read past the budget fails"
    );
}
