use std::collections::HashMap;

use nodedb_types::{PayloadIndexKind, Value};
use nodedb_vector::collection::FilterPredicate;
use nodedb_wal::TombstoneSet;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::wal::{VectorRestoreIndex, VectorRestoreLive, VectorSidecarVersion};

const DB: u64 = 0;
const TID: u64 = 1;
const COLLECTION: &str = "vp_restore";

fn tagged(tag: &str) -> Vec<u8> {
    let mut fields = HashMap::new();
    fields.insert("tag".to_string(), Value::String(tag.into()));
    zerompk::to_msgpack_vec(&fields).expect("encode sidecar")
}

fn row(surrogate: u32, vector: Vec<f32>, sys_from: i64, tag: &str) -> VectorRestoreRedo {
    VectorRestoreRedo {
        collection: COLLECTION.into(),
        field_name: "emb".into(),
        surrogate,
        dim: 3,
        multi: false,
        ended: Vec::new(),
        live: Some(VectorRestoreLive {
            vectors: vec![vector],
            sys_from,
        }),
        end_live_at: None,
        vector_primary: true,
        sidecar: vec![VectorSidecarVersion {
            sys_from,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: Some(tagged(tag)),
        }],
        primary_index: Some(VectorRestoreIndex {
            quantization: nodedb_types::VectorQuantization::default(),
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: vec![("tag".into(), PayloadIndexKind::Equality)],
        }),
        clone_copy_at: None,
    }
}

fn replay(core: &mut CoreLoop, redo: &VectorRestoreRedo, lsn: u64) -> Option<bool> {
    let payload = redo.encode().expect("encode redo");
    let tombstones = TombstoneSet::new();
    core.try_replay_vector_restore(&payload, TID, DB, lsn, &tombstones.for_database(DB))
}

/// The surrogates whose live node the payload bitmap of `tag` admits.
fn tagged_rows(core: &CoreLoop, tag: &str) -> Vec<u32> {
    let key = CoreLoop::vector_index_key(DB, TID, COLLECTION, "emb");
    let coll = core.vector_collections.get(&key).expect("the index");
    let bitmap = coll
        .payload
        .pre_filter(&FilterPredicate::Eq {
            field: "tag".into(),
            value: Value::String(tag.into()),
        })
        .expect("the tag field carries a payload bitmap");
    let mut rows: Vec<u32> = bitmap
        .iter()
        .filter_map(|id| coll.get_surrogate(id))
        .map(|s| s.as_u32())
        .collect();
    rows.sort_unstable();
    rows
}

/// Restart replay of restored vector-primary rows indexes each row's
/// sidecar fields under its live node. A second replay of a record
/// leaves one entry per row, under the row's newest node.
#[test]
fn a_replayed_restored_row_fills_its_payload_bitmap() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let first = row(1, vec![1.0, 0.0, 0.0], 100, "first");
    let second = row(2, vec![0.0, 1.0, 0.0], 110, "second");
    assert_eq!(replay(&mut core, &first, 10), Some(true));
    assert_eq!(replay(&mut core, &second, 11), Some(true));
    assert_eq!(replay(&mut core, &first, 12), Some(true));

    assert_eq!(tagged_rows(&core, "first"), vec![1]);
    assert_eq!(tagged_rows(&core, "second"), vec![2]);
}

/// A clone copy installs where the clone holds no version of the row,
/// and a copy of a row the clone already holds writes nothing.
#[test]
fn a_clone_copy_installs_only_where_the_row_holds_no_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let mut copy = row(1, vec![1.0, 0.0, 0.0], 100, "first");
    copy.clone_copy_at = Some(100);
    assert_eq!(replay(&mut core, &copy, 10), Some(true));
    assert_eq!(tagged_rows(&core, "first"), vec![1]);

    let mut again = row(1, vec![0.0, 0.0, 1.0], 100, "other");
    again.clone_copy_at = Some(100);
    assert_eq!(replay(&mut core, &again, 11), Some(false));
    assert_eq!(tagged_rows(&core, "first"), vec![1]);
    assert!(tagged_rows(&core, "other").is_empty());
}
