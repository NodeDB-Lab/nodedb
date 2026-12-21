use std::collections::HashMap;

use nodedb_types::Value;
use nodedb_wal::TombstoneSet;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::wal::{VectorRestoreLive, VectorSidecarVersion};

const DB: u64 = 0;
const TID: u64 = 1;
const COLLECTION: &str = "vp_restore";

fn tagged(tag: &str) -> Vec<u8> {
    let mut fields = HashMap::new();
    fields.insert("tag".to_string(), Value::String(tag.into()));
    zerompk::to_msgpack_vec(&fields).expect("encode sidecar")
}

/// Restart replay of a restored vector-primary row stores every sidecar
/// version in the tagged encoding, at its system time and valid
/// interval. A second replay of the record leaves the same bytes.
#[test]
fn a_replayed_restored_row_stores_its_tagged_sidecar() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let redo = VectorRestoreRedo {
        collection: COLLECTION.into(),
        field_name: "emb".into(),
        surrogate: 7,
        dim: 3,
        multi: false,
        ended: Vec::new(),
        live: Some(VectorRestoreLive {
            vectors: vec![vec![1.0, 0.0, 0.0]],
            sys_from: 100,
        }),
        end_live_at: None,
        vector_primary: true,
        sidecar: vec![
            VectorSidecarVersion {
                sys_from: 100,
                valid_from_ms: 5,
                valid_until_ms: 50,
                body: Some(tagged("first")),
            },
            VectorSidecarVersion {
                sys_from: 200,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: Some(tagged("second")),
            },
        ],
        primary_index: None,
        clone_copy_at: None,
    };
    let payload = redo.encode().expect("encode redo");
    let tombstones = TombstoneSet::new();
    for lsn in [10, 11] {
        let applied =
            core.try_replay_vector_restore(&payload, TID, DB, lsn, &tombstones.for_database(DB));
        assert_eq!(applied, Some(true), "replay {lsn} installs the row");
    }

    let key = StorageKey::for_surrogate(Surrogate::new(7));
    let read = |sys: i64, valid: Option<i64>| {
        core.sparse
            .versioned_get_as_of(DB, TID, COLLECTION, &key, Some(sys), valid)
            .expect("read sidecar")
    };
    assert_eq!(read(150, None), Some(tagged("first")));
    assert_eq!(read(150, Some(10)), Some(tagged("first")));
    assert_eq!(read(150, Some(60)), None, "outside its valid interval");
    assert_eq!(read(250, None), Some(tagged("second")));
    let current = core
        .sparse
        .get(DB, TID, COLLECTION, &key)
        .expect("read current")
        .expect("a current sidecar");
    let fields: HashMap<String, Value> =
        zerompk::from_msgpack(&current).expect("the sidecar decodes tagged");
    assert_eq!(fields.get("tag"), Some(&Value::String("second".into())));
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(DB, TID, COLLECTION, &key)
            .expect("newest version"),
        Some(200),
        "a second replay writes no version of its own"
    );
}
