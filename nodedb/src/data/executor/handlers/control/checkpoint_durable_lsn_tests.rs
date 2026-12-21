use nodedb_array::types::ArrayId;
use nodedb_bridge::buffer::RingBuffer;

use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

fn open_core(dir: &std::path::Path) -> CoreLoop {
    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("CoreLoop::open")
}

/// Records apply out of LSN order. The record at 20 is still on its way
/// while 30 applied, so the watermark is 30 and the outcome floor 10.
/// Every engine, and the whole checkpoint, reports the floor: truncating
/// below 30 would delete the record at 20, which no checkpoint holds.
/// Once the floor passes 30, the reported LSN follows it.
#[test]
fn a_checkpoint_never_reports_past_a_record_in_flight() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(10));
    core.floors.applied_prefix.note_applied(Lsn::new(30));
    core.watermark = Lsn::new(30);

    let reported = [
        core.checkpoint_kv_durable_lsn(),
        core.checkpoint_sparse_vector_durable_lsn(),
        core.checkpoint_sync_hwm_durable_lsn(),
        core.checkpoint_columnar_durable_lsn(),
        core.checkpoint_graph_label_durable_lsn(),
        core.checkpoint_array_durable_lsn(),
        core.checkpoint_ts_durable_lsn(),
        core.checkpoint_vector_durable_lsn(),
        core.checkpoint_crdt_durable_lsn(),
        core.checkpoint_spatial_durable_lsn(),
    ];
    assert!(
        reported.iter().all(|lsn| *lsn == Lsn::new(10)),
        "every engine reports the outcome floor, not the watermark: {reported:?}"
    );
    let checkpoint_lsn = |core: &mut CoreLoop| {
        let response =
            core.execute_checkpoint(&crate::data::executor::core_loop::tests::make_default_task());
        let bytes: [u8; 8] = response.payload.as_bytes()[..8]
            .try_into()
            .expect("an 8-byte LSN");
        Lsn::new(u64::from_le_bytes(bytes))
    };
    assert_eq!(checkpoint_lsn(&mut core), Lsn::new(10));

    // The record at 20 applied and answered: the floor passes 30.
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(30));
    assert_eq!(
        checkpoint_lsn(&mut core),
        Lsn::new(30),
        "truncation advances once the in-flight record settles"
    );
}

/// The clamp is the whole point of this module: on flush failure the
/// contributor must return the LAST-KNOWN durable LSN, never the floor.
/// Returning the floor would widen `WalManager::truncate_before` over
/// exactly the state the flush just failed to write.
#[test]
fn columnar_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);

    // Occupy the checkpoint directory's path with a FILE so the flush's
    // `create_dir_all` fails and it can publish nothing.
    std::fs::write(dir.path().join("columnar-ckpt"), b"not a directory")
        .expect("write blocking file");

    assert_eq!(
        core.checkpoint_columnar_durable_lsn(),
        Lsn::ZERO,
        "a fresh core has flushed nothing, so a failed flush must clamp to \
         zero rather than authorise truncating up to the floor"
    );
    assert_eq!(core.floors.columnar_durable_lsn, Lsn::ZERO);
}

/// A successful flush advances the contributor's field AND returns the same
/// LSN — the two must not drift, since the field is what a later failure
/// clamps back to.
#[test]
fn columnar_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));

    assert_eq!(core.checkpoint_columnar_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.columnar_durable_lsn, Lsn::new(750));
}

/// Same clamp for the graph node labels: a failed flush must not authorise
/// deleting the `GraphNodeLabelSet` records that are the labels' only other
/// copy.
#[test]
fn graph_label_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    core.csr_partition_mut(0, 7)
        .add_node_label("alice", "Person")
        .expect("label a node so the flush has state to lose");

    // Occupy the checkpoint directory's path with a FILE so the flush's
    // `create_dir_all` fails and it can publish nothing.
    std::fs::write(dir.path().join("graph-label-ckpt"), b"not a directory")
        .expect("write blocking file");

    assert_eq!(
        core.checkpoint_graph_label_durable_lsn(),
        Lsn::ZERO,
        "a fresh core has flushed nothing, so a failed flush must clamp to \
         zero rather than authorise truncating up to the floor"
    );
    assert_eq!(core.floors.graph_label_durable_lsn, Lsn::ZERO);
}

#[test]
fn graph_label_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));

    assert_eq!(core.checkpoint_graph_label_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.graph_label_durable_lsn, Lsn::new(750));
}

/// Open an array holding one un-flushed cell, and return its id and the
/// engine-root directory whose loss makes the next flush fail.
fn open_array_with_a_pending_cell(core: &mut CoreLoop) -> (ArrayId, std::path::PathBuf) {
    use nodedb_array::schema::ArraySchemaBuilder;
    use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
    use nodedb_array::schema::dim_spec::{DimSpec, DimType};
    use nodedb_array::types::cell_value::value::CellValue;
    use nodedb_array::types::coord::value::CoordValue;
    use nodedb_array::types::domain::{Domain, DomainBound};

    let schema = ArraySchemaBuilder::new("grid")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .expect("build schema");
    let id = ArrayId::new(nodedb_types::TenantId::new(1), "grid");
    core.array_engine
        .open_array(id.clone(), std::sync::Arc::new(schema), 0xA55E7)
        .expect("open array");
    core.array_engine
        .put_cells(
            &id,
            0,
            vec![crate::engine::array::wal::ArrayPutCell {
                coord: vec![CoordValue::Int64(1)],
                attrs: vec![CellValue::Int64(7)],
                surrogate: nodedb_types::Surrogate::new(1),
                system_from_ms: 1,
                valid_from_ms: 0,
                valid_until_ms: i64::MAX,
            }],
            10,
        )
        .expect("put a cell so the memtable is non-empty");
    let root = core.array_engine.config().root.clone();
    (id, root)
}

/// The array engine's durable form is its segments, so a flush that cannot
/// write one must clamp exactly like the file-based checkpoints: the cell it
/// failed to persist still lives only in the memtable and the WAL.
#[test]
fn array_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    let (_id, root) = open_array_with_a_pending_cell(&mut core);

    // Remove the engine root out from under the open store so the segment
    // write has nowhere to land.
    std::fs::remove_dir_all(&root).expect("remove array engine root");

    assert_eq!(
        core.checkpoint_array_durable_lsn(),
        Lsn::ZERO,
        "a flush that could not write its segment must clamp to zero rather \
         than authorise truncating the ArrayPut records for the cell it lost"
    );
    assert_eq!(core.floors.array_durable_lsn, Lsn::ZERO);
}

#[test]
fn array_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));
    open_array_with_a_pending_cell(&mut core);

    assert_eq!(core.checkpoint_array_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.array_durable_lsn, Lsn::new(750));
}

const TS_COLLECTION: &str = "metrics";

/// Put one un-flushed row in a timeseries memtable and return its key.
fn ts_memtable_with_a_pending_row(
    core: &mut CoreLoop,
) -> (
    nodedb_types::DatabaseId,
    nodedb_types::TenantId,
    &'static str,
) {
    use crate::engine::timeseries::columnar_memtable::{ColumnarMemtable, ColumnarMemtableConfig};

    let db = nodedb_types::DatabaseId::DEFAULT;
    let tid = nodedb_types::TenantId::new(1);
    let mut mt = ColumnarMemtable::new_metric(ColumnarMemtableConfig::default());
    mt.ingest_row(
        1,
        &[
            crate::engine::timeseries::columnar_memtable::ColumnValue::Timestamp(1_000),
            crate::engine::timeseries::columnar_memtable::ColumnValue::Float64(42.0),
        ],
    )
    .expect("metric row");
    core.columnar_memtables
        .insert((db, tid, TS_COLLECTION.to_string()), mt);
    (db, tid, TS_COLLECTION)
}

/// The timeseries engine's durable form is its L1 partitions, so a flush
/// that cannot write one must clamp exactly like the file-based checkpoints:
/// the row it failed to persist still lives only in the memtable and the
/// WAL.
#[test]
fn timeseries_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    let (db, tid, collection) = ts_memtable_with_a_pending_row(&mut core);

    // Occupy the collection's segment directory path with a FILE so the
    // partition write has nowhere to land.
    let tenant_dir = dir
        .path()
        .join("ts")
        .join(db.as_u64().to_string())
        .join(tid.as_u64().to_string());
    std::fs::create_dir_all(&tenant_dir).expect("create tenant dir");
    std::fs::write(tenant_dir.join(collection), b"not a directory").expect("write blocking file");

    assert_eq!(
        core.checkpoint_ts_durable_lsn(),
        Lsn::ZERO,
        "a flush that could not write its partition must clamp to zero rather \
         than authorise truncating the TimeseriesBatch records for the rows it lost"
    );
    assert_eq!(core.floors.ts_durable_lsn, Lsn::ZERO);
}

#[test]
fn timeseries_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));
    ts_memtable_with_a_pending_row(&mut core);

    assert_eq!(core.checkpoint_ts_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.ts_durable_lsn, Lsn::new(750));
}

const VECTOR_TENANT: u64 = 1;

/// Put one un-flushed vector in a collection so the flush has state to lose.
///
/// Inserted with a surrogate and no document behind it — the shape a
/// `VectorOp::Insert` produces, which is exactly the state
/// `rebuild_vector_indexes_from_store` cannot rebuild, since its boot scan
/// only ever sees vectors that arrived inside a redb `sparse` document.
fn vector_collection_with_a_pending_vector(core: &mut CoreLoop) {
    use crate::engine::vector::collection::VectorCollection;
    use crate::engine::vector::hnsw::HnswParams;

    let mut coll = VectorCollection::new(4, HnswParams::default());
    coll.insert_with_surrogate(vec![0.1, 0.2, 0.3, 0.4], nodedb_types::Surrogate::new(1))
        .unwrap();
    core.vector_collections.insert(
        (
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(VECTOR_TENANT),
            "docs:emb".to_string(),
        ),
        coll,
    );
}

/// Same clamp for the vector indexes: a failed flush must not authorise
/// deleting the `VectorOp::Insert` records that are the only other copy of
/// every vector written without a document.
#[test]
fn vector_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    vector_collection_with_a_pending_vector(&mut core);

    // Occupy the checkpoint directory's path with a FILE so the flush's
    // `create_dir_all` fails and it can publish nothing.
    std::fs::write(dir.path().join("vector-ckpt"), b"not a directory")
        .expect("write blocking file");

    assert_eq!(
        core.checkpoint_vector_durable_lsn(),
        Lsn::ZERO,
        "a fresh core has flushed nothing, so a failed flush must clamp to \
         zero rather than authorise truncating up to the floor"
    );
    assert_eq!(core.floors.vector_durable_lsn, Lsn::ZERO);
}

#[test]
fn vector_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));
    vector_collection_with_a_pending_vector(&mut core);

    assert_eq!(core.checkpoint_vector_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.vector_durable_lsn, Lsn::new(750));
}

/// Same clamp for the CRDT engines: a failed flush must not authorise
/// deleting the delta records that are the only other copy of the Loro
/// state it did not write.
#[test]
fn crdt_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    core.get_crdt_engine(
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
    )
    .expect("create a CRDT engine so the flush has a tenant to export");

    // Occupy the checkpoint directory's path with a FILE so the flush's
    // `create_dir_all` fails and it can publish nothing.
    std::fs::write(dir.path().join("crdt-ckpt"), b"not a directory").expect("write blocking file");

    assert_eq!(
        core.checkpoint_crdt_durable_lsn(),
        Lsn::ZERO,
        "a fresh core has flushed nothing, so a failed flush must clamp to \
         zero rather than authorise truncating up to the floor"
    );
    assert_eq!(core.floors.crdt_durable_lsn, Lsn::ZERO);
}

#[test]
fn crdt_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));
    core.get_crdt_engine(
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
    )
    .expect("create a CRDT engine");

    assert_eq!(core.checkpoint_crdt_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.crdt_durable_lsn, Lsn::new(750));
}

/// Put one un-flushed entry in an R-tree so the flush has state to lose.
fn spatial_index_with_a_pending_entry(core: &mut CoreLoop) {
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(1),
        nodedb_mem::EngineId::Spatial,
    );
    let mut rtree =
        crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84);
    rtree.insert(crate::engine::spatial::RTreeEntry {
        id: 1,
        bbox: nodedb_types::BoundingBox::new(0.0, 0.0, 1.0, 1.0),
    });
    core.spatial_indexes.insert(
        (
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(1),
            "places".to_string(),
            "geom".to_string(),
        ),
        rtree,
    );
}

/// Same clamp for the spatial R-trees. Nothing rebuilds a document
/// collection's geometry entries, so a failed flush that still reported the
/// watermark would delete their only other copy — and the loss is silent:
/// the rows stay, only the predicate stops matching them.
#[test]
fn spatial_flush_failure_clamps_to_the_last_known_durable_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(900);
    spatial_index_with_a_pending_entry(&mut core);

    // Occupy the checkpoint directory's path with a FILE so the flush's
    // `create_dir_all` fails and it can publish nothing.
    std::fs::write(dir.path().join("spatial-ckpt"), b"not a directory")
        .expect("write blocking file");

    assert_eq!(
        core.checkpoint_spatial_durable_lsn(),
        Lsn::ZERO,
        "a fresh core has flushed nothing, so a failed flush must clamp to \
         zero rather than authorise truncating up to the floor"
    );
    assert_eq!(core.floors.spatial_durable_lsn, Lsn::ZERO);
}

#[test]
fn spatial_flush_success_advances_and_returns_the_floor() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    core.watermark = Lsn::new(750);
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(750));
    spatial_index_with_a_pending_entry(&mut core);

    assert_eq!(core.checkpoint_spatial_durable_lsn(), Lsn::new(750));
    assert_eq!(core.floors.spatial_durable_lsn, Lsn::new(750));
}

/// FTS is the one engine on this core declared safe with no contributor,
/// and this is the proof the declaration rests on: index a document, drop
/// the core, and reopen it having written NO checkpoint file of any kind and
/// replayed no WAL. The postings come back because `index_document` commits
/// them to the same redb database the documents live in, so there is no
/// flush that could fail and no LSN that could be overstated.
///
/// If this test ever fails, FTS has acquired memory-only state and needs a
/// contributor in this module like every other engine.
#[test]
fn fts_postings_survive_a_reopen_with_no_checkpoint_file_and_no_wal() {
    use nodedb_fts::FtsSearchParams;
    use nodedb_fts::posting::QueryMode;

    let dir = tempfile::tempdir().expect("tempdir");
    let db = nodedb_types::DatabaseId::DEFAULT.as_u64();
    let tid = nodedb_types::TenantId::new(1);

    {
        let core = open_core(dir.path());
        core.inverted
            .index_document(
                db,
                tid,
                "docs",
                nodedb_types::Surrogate::new(7),
                &crate::engine::sparse::inverted::test_support::body("quick brown fox"),
            )
            .expect("index a document");
    }

    // The whole claim is that no flush was needed: nothing may have written
    // an FTS checkpoint, because there is no such thing to write.
    assert!(
        !dir.path().join("fts-ckpt").exists(),
        "FTS must have no checkpoint directory — its durability is redb's, \
         not a checkpoint file's"
    );

    let core = open_core(dir.path());
    let hits = core
        .inverted
        .search(
            db,
            tid,
            "docs",
            FtsSearchParams {
                query: "brown",
                top_k: 10,
                fuzzy_enabled: false,
                mode: QueryMode::And,
                prefilter: None,
            },
        )
        .expect("search the reopened index");

    assert_eq!(
        hits.len(),
        1,
        "the posting must survive a reopen with no checkpoint and no WAL \
         replay — it was committed to redb with the document write"
    );
}
