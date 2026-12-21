use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::index_config::{IndexConfig, IndexType};
use crate::types::{DatabaseId, TenantId};

const TID: u64 = 1;
const DIM: usize = 4;

/// Distinct per `i`: the first component is `i + 1`.
fn vector(i: usize) -> Vec<f32> {
    vec![
        (i + 1) as f32,
        (i % 7 + 1) as f32,
        (i % 11 + 1) as f32,
        (i % 13 + 1) as f32,
    ]
}

fn ivf_collection() -> VectorCollection {
    VectorCollection::with_index_config(
        DIM,
        IndexConfig {
            index_type: IndexType::IvfPq,
            pq_m: 2,
            ivf_cells: 2,
            ivf_nprobe: 2,
            ..IndexConfig::default()
        },
    )
}

fn memory() -> nodedb_mem::ScopedMemory {
    nodedb_mem::ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        nodedb_mem::EngineId::Vector,
    )
}

fn capture(core: &CoreLoop, key: &VectorIndexKey) -> VectorWriteUndo {
    let undo = core
        .capture_vector_write_undo(VectorWriteTarget {
            index_key: key,
            tid: TID,
            collection: "docs",
            surrogates: &[],
            ids: &[],
            sidecars: false,
        })
        .expect("capture undo");
    let UndoEntry::VectorWrite(undo) = undo else {
        panic!("a vector write captures a VectorWrite undo");
    };
    *undo
}

/// The inserts of a rolled-back write leave a trained IVF-PQ index: it
/// holds the vectors and the training it held before the write.
#[test]
fn a_rolled_back_write_withdraws_its_ivf_inserts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(TID), "docs:".into());
    let mut coll = ivf_collection();
    for i in 0..256 {
        coll.insert(vector(i)).unwrap();
    }
    coll.train_ivf(memory(), 1).unwrap();
    core.vector_collections.insert(key.clone(), coll);

    let undo = capture(&core, &key);
    if let Some(coll) = core.vector_collections.get_mut(&key) {
        for i in 256..260 {
            coll.insert(vector(i)).unwrap();
        }
    }
    core.apply_undo_vector_write(0, undo)
        .expect("undo vector write");

    let coll = core
        .vector_collections
        .get_mut(&key)
        .expect("collection stays");
    assert_eq!(coll.live_count(), 256);
    assert!(coll.ivf_index().is_some_and(|ivf| ivf.is_trained()));
    assert!(
        coll.search(&vector(258), 300, 64)
            .unwrap()
            .iter()
            .all(|r| r.id < 256),
        "no vector the write inserted is found"
    );
    assert_eq!(
        coll.insert(vector(300)).unwrap(),
        256,
        "the id counter is back"
    );
}

/// A rolled-back vector-primary write removes the sidecar version it
/// appended: the row reads as before at every system time.
#[test]
fn a_rolled_back_write_removes_its_sidecar_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(TID), "docs:".into());
    let surrogate = Surrogate::new(9);
    let row = StorageKey::for_surrogate(surrogate);
    core.sparse
        .put(0, TID, "docs", &row, b"before", 100)
        .expect("seed sidecar");

    let undo = core
        .capture_vector_write_undo(VectorWriteTarget {
            index_key: &key,
            tid: TID,
            collection: "docs",
            surrogates: &[surrogate],
            ids: &[],
            sidecars: true,
        })
        .expect("capture undo");
    let UndoEntry::VectorWrite(undo) = undo else {
        panic!("a vector write captures a VectorWrite undo");
    };
    core.sparse
        .put(0, TID, "docs", &row, b"after", 200)
        .expect("write sidecar");
    core.apply_undo_vector_write(0, *undo)
        .expect("undo vector write");

    assert_eq!(
        core.sparse.get(0, TID, "docs", &row).unwrap(),
        Some(b"before".to_vec())
    );
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(0, TID, "docs", &row)
            .unwrap(),
        Some(100),
        "the rolled-back version leaves no history"
    );
}

/// An IVF-PQ collection the rolled-back write created is removed.
#[test]
fn a_rolled_back_write_removes_the_ivf_collection_it_created() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(TID), "docs:".into());

    let undo = capture(&core, &key);
    let mut coll = ivf_collection();
    coll.insert(vector(0)).unwrap();
    core.vector_collections.insert(key.clone(), coll);
    core.apply_undo_vector_write(0, undo)
        .expect("undo vector write");

    assert!(!core.vector_collections.contains_key(&key));
}

/// Replacing an existing vector-primary row appends one sparse version
/// and updates the payload bitmap cleanly so an undo restores the prior
/// node, sidecar, and bitmap entries.
#[test]
fn replacing_an_existing_row_undoes_one_sparse_version_and_bitmap() {
    use nodedb_physical::physical_plan::VectorDirectWriteIntent;
    use nodedb_types::{PayloadIndexKind, RlsWriteCheck, VectorQuantization, VectorStorageDtype};
    use nodedb_vector::collection::FilterPredicate;

    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::make_default_task;
    use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let surrogate = Surrogate::new(11);
    let indexes = [("tag".to_string(), PayloadIndexKind::Equality)];
    let encode = |tag: &str| {
        zerompk::to_msgpack_vec(&HashMap::from([(
            "tag".to_string(),
            Value::String(tag.into()),
        )]))
        .expect("encode")
    };
    let key = CoreLoop::vector_index_key(0, TID, "vp_replace", "emb");

    let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
        task: &task,
        tid: TID,
        collection: "vp_replace",
        field: "emb",
        surrogate,
        vector: &[1.0, 0.0, 0.0, 0.0],
        payload: &encode("old"),
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: &indexes,
        intent: VectorDirectWriteIntent::Upsert,
        on_conflict_updates: &[],
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: &[],
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let undo = core
        .capture_vector_write_undo(VectorWriteTarget {
            index_key: &key,
            tid: TID,
            collection: "vp_replace",
            surrogates: &[surrogate],
            ids: &[],
            sidecars: true,
        })
        .expect("capture");
    let UndoEntry::VectorWrite(undo) = undo else {
        panic!("expected VectorWrite");
    };

    let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
        task: &task,
        tid: TID,
        collection: "vp_replace",
        field: "emb",
        surrogate,
        vector: &[0.0, 1.0, 0.0, 0.0],
        payload: &encode("new"),
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: &indexes,
        intent: VectorDirectWriteIntent::Upsert,
        on_conflict_updates: &[],
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: &[],
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    core.apply_undo_vector_write(0, *undo).expect("undo");

    let coll = &core.vector_collections[&key];
    let old_bm = coll
        .payload
        .pre_filter(&FilterPredicate::Eq {
            field: "tag".into(),
            value: Value::String("old".into()),
        })
        .expect("indexed");
    let new_bm = coll
        .payload
        .pre_filter(&FilterPredicate::Eq {
            field: "tag".into(),
            value: Value::String("new".into()),
        })
        .expect("indexed");
    assert_eq!(
        old_bm.iter().collect::<Vec<_>>(),
        vec![coll.local_for_surrogate(surrogate).expect("restored node")]
    );
    assert!(new_bm.is_empty());
    assert_eq!(
        core.vector_sidecar_bytes(0, TID, "vp_replace", surrogate)
            .expect("sidecar"),
        Some(encode("old"))
    );
}
