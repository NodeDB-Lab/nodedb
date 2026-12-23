use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::columnar_row_key::columnar_spatial_doc_id;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_plan::ColumnarOp;
use nodedb_types::{RlsWriteCheck, Value};

const TID: u64 = 1;
const COLLECTION: &str = "trunc_cols";

fn task() -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TID),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        None,
    )
}

fn key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    )
}

fn point_row(id: &str, x: f64, y: f64) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        (
            "loc".to_string(),
            Value::String(format!("{{\"type\":\"Point\",\"coordinates\":[{x},{y}]}}")),
        ),
    ]))
}

fn schema_bytes() -> Vec<u8> {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("valid schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

fn seed(core: &mut CoreLoop, task: &ExecutionTask, rows: Vec<Value>) {
    let payload =
        nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode insert payload");
    let schema = schema_bytes();
    let resp = core.execute_columnar_insert(
        task,
        crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(
        resp.status,
        Status::Ok,
        "seed failed: {:?}",
        resp.error_code
    );
}

fn rtree_entries(core: &CoreLoop) -> usize {
    core.spatial_indexes
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            COLLECTION.to_string(),
            "loc".to_string(),
        ))
        .map(|rt| rt.entries().len())
        .unwrap_or(0)
}

fn live_rows(core: &CoreLoop) -> usize {
    core.columnar_engines
        .get(&key())
        .map(|e| e.live_row_count())
        .unwrap_or(0)
}

#[test]
fn autocommit_truncate_empties_rows_and_rtree_entries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = task();
    seed(
        &mut core,
        &task,
        vec![point_row("a", 1.0, 1.0), point_row("b", 2.0, 2.0)],
    );
    assert_eq!(live_rows(&core), 2);
    assert_eq!(rtree_entries(&core), 2);

    let resp = core.execute_columnar_truncate(
        &task,
        COLLECTION,
        TruncateHistory::Close { system_from: None },
        None,
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(live_rows(&core), 0);
    assert_eq!(rtree_entries(&core), 0);
    assert!(core.spatial_doc_map.is_empty());

    seed(&mut core, &task, vec![point_row("z", 9.0, 9.0)]);
    assert_eq!(live_rows(&core), 1);
    assert_eq!(rtree_entries(&core), 1);

    // The truncated rows stay as history: an all-versions read sees
    // every row the collection ever held.
    let engine = core.columnar_engines.get(&key()).expect("engine");
    assert_eq!(
        engine
            .scan_memtable_versions(nodedb_columnar::VersionCut::All)
            .count(),
        3
    );
}

#[test]
fn truncate_of_an_unknown_collection_reports_zero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let resp = core.execute_columnar_truncate(
        &task(),
        COLLECTION,
        TruncateHistory::Close { system_from: None },
        None,
    );
    assert_eq!(resp.status, Status::Ok);
}

#[test]
fn batch_truncate_undo_restores_rows_and_rtree_entries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = task();
    seed(
        &mut core,
        &task,
        vec![point_row("a", 1.0, 1.0), point_row("b", 2.0, 2.0)],
    );

    let mut undo = Vec::new();
    let resp = core.execute_columnar_truncate(
        &task,
        COLLECTION,
        TruncateHistory::Close { system_from: None },
        Some(&mut undo),
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(live_rows(&core), 0);
    assert_eq!(rtree_entries(&core), 0);

    core.rollback_undo_log(0, TID, undo).expect("rollback");
    assert_eq!(live_rows(&core), 2, "pre-truncate rows are back");
    assert_eq!(
        rtree_entries(&core),
        2,
        "pre-truncate R-tree entries are back"
    );
    let held = [columnar_spatial_doc_id(b"a"), columnar_spatial_doc_id(b"b")];
    assert!(
        core.spatial_doc_map.values().all(|d| held.contains(d)),
        "only the pre-truncate rows hold entries: {:?}",
        core.spatial_doc_map
    );
}

mod bitemporal {
    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

    use super::*;

    fn schema() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("_ts_system", ColumnType::Int64),
            ColumnDef::required("_ts_valid_from", ColumnType::Int64),
            ColumnDef::required("_ts_valid_until", ColumnType::Int64),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("valid")
    }

    fn version(ts: i64, id: i64, v: i64) -> Vec<Value> {
        vec![
            Value::Integer(ts),
            Value::Integer(0),
            Value::Integer(i64::MAX),
            Value::Integer(id),
            Value::Integer(v),
        ]
    }

    fn seeded_core(dir: &std::path::Path) -> (CoreLoop, impl Sized, impl Sized) {
        let (mut core, tx, rx) = make_core_with_dir(dir);
        let mut engine = nodedb_columnar::MutationEngine::new(COLLECTION.to_string(), schema());
        engine.insert(&version(100, 1, 10), 0).expect("insert");
        engine.insert(&version(200, 2, 20), 0).expect("insert");
        core.columnar_engines.insert(key(), engine);
        (core, tx, rx)
    }

    /// The id and value each row a read at `cut` emits, sorted.
    fn read(core: &CoreLoop, cut: Option<i64>) -> Vec<(i64, i64)> {
        let cut = cut.map_or(
            nodedb_columnar::VersionCut::Current,
            nodedb_columnar::VersionCut::At,
        );
        let engine = core.columnar_engines.get(&key()).expect("engine");
        let mut out: Vec<(i64, i64)> = engine
            .scan_memtable_versions(cut)
            .map(|row| match row.expect("read").2.as_slice() {
                [_, _, _, Value::Integer(id), Value::Integer(v)] => (*id, *v),
                other => panic!("unexpected cells {other:?}"),
            })
            .collect();
        out.sort_unstable();
        out
    }

    /// A bitemporal truncate closes every current key with a tombstone
    /// at the statement's ordinal raised per key, and keeps every
    /// version: a read before it returns the rows. Its undo reverses it.
    #[test]
    fn a_bitemporal_truncate_closes_every_key_and_keeps_history() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = seeded_core(dir.path());
        let mut undo = Vec::new();
        let resp = core.execute_columnar_truncate(
            &task(),
            COLLECTION,
            TruncateHistory::Close {
                system_from: Some(150),
            },
            Some(&mut undo),
        );
        assert_eq!(resp.status, Status::Ok);

        let engine = core.columnar_engines.get(&key()).expect("engine");
        assert_eq!(engine.memtable().row_count(), 4, "2 versions, 2 tombstones");
        assert_eq!(engine.live_row_count(), 0);
        let stamps: Vec<i64> = engine
            .scan_memtable_versions(nodedb_columnar::VersionCut::All)
            .map(|row| match row.expect("read").2.first() {
                Some(Value::Integer(ts)) => *ts,
                other => panic!("no stamp: {other:?}"),
            })
            .collect();
        assert_eq!(stamps, vec![100, 200, 150, 201], "raised per key");
        assert!(read(&core, None).is_empty(), "no current row");
        assert_eq!(read(&core, Some(149)), vec![(1, 10)], "before id 1 closes");
        assert_eq!(read(&core, Some(200)), vec![(2, 20)], "before id 2 closes");

        core.rollback_undo_log(0, TID, undo).expect("rollback");
        let engine = core.columnar_engines.get(&key()).expect("engine");
        assert_eq!(engine.memtable().row_count(), 2);
        assert_eq!(engine.live_row_count(), 2);
        assert_eq!(engine.closed_location(&encode_pk(&Value::Integer(1))), None);
        assert_eq!(read(&core, None), vec![(1, 10), (2, 20)]);
    }

    /// A truncate that erases history removes every version of a
    /// bitemporal collection.
    #[test]
    fn an_erasing_truncate_removes_every_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = seeded_core(dir.path());
        let resp =
            core.execute_columnar_truncate(&task(), COLLECTION, TruncateHistory::Erase, None);
        assert_eq!(resp.status, Status::Ok);
        let engine = core.columnar_engines.get(&key()).expect("engine");
        assert_eq!(engine.memtable().row_count(), 0);
    }
}
