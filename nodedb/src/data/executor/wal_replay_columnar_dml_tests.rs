use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp, UpdateValue};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Value};
use nodedb_wal::TombstoneSet;

use super::CoreLoop;

const TID: u64 = 1;
const COLLECTION: &str = "m";

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

fn insert_plan(rows: Vec<Value>) -> PhysicalPlan {
    // Must match what the planner emits (`rows_to_msgpack_array`): a plain
    // msgpack array of row maps. `zerompk::to_msgpack_vec` on a `Value`
    // would emit the tagged `[variant, payload]` enum encoding instead,
    // which the replay path decodes as zero rows.
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows))
        .expect("encode columnar insert payload");
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        payload,
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn row(id: i64, v: i64) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("v".to_string(), Value::Integer(v)),
    ]))
}

fn eq_filter_bytes(field: &str, value: Value) -> Vec<u8> {
    let filters = vec![ScanFilter {
        field: field.to_string(),
        op: FilterOp::Eq,
        value,
        clauses: Vec::new(),
        expr: None,
    }];
    zerompk::to_msgpack_vec(&filters).expect("encode filters")
}

fn append_via_autocommit(plans: &[PhysicalPlan]) -> Vec<nodedb_wal::WalRecord> {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for plan in plans {
        let outcome = wal_append_if_write(
            &wal,
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            plan,
        )
        .expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "columnar predicate DML autocommit writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

fn scan_ids(core: &mut CoreLoop) -> Vec<(i64, i64)> {
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    let engine = core
        .columnar_engines
        .get(&key)
        .expect("columnar engine present after replay");
    let schema = engine.schema();
    // Schema-inferred column order comes from `HashMap` iteration and is
    // not guaranteed stable, so look up each field by name rather than by
    // position.
    let id_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "id")
        .expect("schema has 'id' column");
    let v_idx = schema
        .columns
        .iter()
        .position(|c| c.name == "v")
        .expect("schema has 'v' column");
    engine
        .scan_memtable_rows()
        .map(|row| {
            let row = row.expect("read");
            let id = match &row[id_idx] {
                Value::Integer(n) => *n,
                other => panic!("expected integer id, got {other:?}"),
            };
            let v = match &row[v_idx] {
                Value::Integer(n) => *n,
                other => panic!("expected integer v, got {other:?}"),
            };
            (id, v)
        })
        .collect()
}

#[test]
fn autocommit_delete_produces_durable_lsn() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters: eq_filter_bytes("id", Value::Integer(2)),
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &delete,
    )
    .expect("wal append delete");
    assert!(
        outcome.lsn.is_some(),
        "autocommit columnar predicate DELETE must be durably WAL-appended \
         (pre-fix: ColumnarOp::Delete fell through the catch-all and was never logged)"
    );
}

#[test]
fn autocommit_update_produces_durable_lsn() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let update = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters: eq_filter_bytes("id", Value::Integer(1)),
        updates: vec![(
            "v".to_string(),
            // `execute_columnar_update` decodes each literal with the
            // plain reader (`value_from_msgpack`), matching the planner's
            // `sql_value_to_msgpack` output — not the tagged `Value` enum
            // encoding `zerompk::to_msgpack_vec(&Value)` would emit.
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::Integer(999)).expect("encode"),
            ),
        )],
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &update,
    )
    .expect("wal append update");
    assert!(
        outcome.lsn.is_some(),
        "autocommit columnar predicate UPDATE must be durably WAL-appended \
         (pre-fix: ColumnarOp::Update fell through the catch-all and was never logged)"
    );
}

#[test]
fn deleted_rows_do_not_reappear_after_replay_from_empty() {
    let insert = insert_plan(vec![row(1, 10), row(2, 20), row(3, 30)]);
    let delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters: eq_filter_bytes("id", Value::Integer(2)),
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });

    let records = append_via_autocommit(&[insert, delete]);

    let mut h = make_core();
    h.core
        .replay_timeseries_wal(&records, 1, &TombstoneSet::new());

    let mut rows = scan_ids(&mut h.core);
    rows.sort();
    assert_eq!(
        rows,
        vec![(1, 10), (3, 30)],
        "deleted row (id=2) must NOT reappear after replay from empty \
         (pre-fix: the Delete was never WAL-logged, so replay only re-ran \
         the Insert and the deleted row resurrected)"
    );
}

#[test]
fn updated_row_present_exactly_once_after_replay_from_empty() {
    let insert = insert_plan(vec![row(1, 10), row(2, 20)]);
    let update = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters: eq_filter_bytes("id", Value::Integer(1)),
        // The planner emits raw msgpack primitives here
        // (`sql_value_to_msgpack`), not the tagged `Value` enum encoding.
        updates: vec![(
            "v".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::Integer(999)).expect("encode"),
            ),
        )],
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    });

    let records = append_via_autocommit(&[insert, update]);

    let mut h = make_core();
    h.core
        .replay_timeseries_wal(&records, 1, &TombstoneSet::new());

    let mut rows = scan_ids(&mut h.core);
    rows.sort();
    assert_eq!(
        rows,
        vec![(1, 999), (2, 20)],
        "updated row must carry the new value exactly once after replay \
         (pre-fix: the Update was never WAL-logged, so the value reverted; \
         a non-idempotent double-apply would instead duplicate the row)"
    );
}

#[test]
fn computed_update_replays_the_expression_against_each_row() {
    use nodedb_query::expr::{BinaryOp, SqlExpr};

    let insert = insert_plan(vec![row(1, 10), row(2, 20)]);
    // `UPDATE t SET v = v + 5`: the record carries the expression, and
    // replay evaluates it against each matched row's pre-image.
    let update = PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters: Vec::new(),
        updates: vec![(
            "v".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("v".to_string())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Integer(5))),
            }),
        )],
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    });

    let records = append_via_autocommit(&[insert, update]);

    let mut h = make_core();
    h.core
        .replay_timeseries_wal(&records, 1, &TombstoneSet::new());

    let mut rows = scan_ids(&mut h.core);
    rows.sort();
    assert_eq!(rows, vec![(1, 15), (2, 25)]);
}

/// Rejects row 5 under surrogate 1 after a replay: the surrogate of the old
/// key. Mutation: replay a resolved update with `MovedRowSurrogates::KeepOld`
/// in every case.
#[test]
fn a_replayed_key_change_stores_the_row_under_the_logged_surrogate() {
    use nodedb_types::Surrogate;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    let mut insert = insert_plan(vec![row(1, 10)]);
    let PhysicalPlan::Columnar(ColumnarOp::Insert {
        surrogates,
        schema_bytes,
        ..
    }) = &mut insert
    else {
        panic!("insert_plan builds an insert");
    };
    *surrogates = vec![Surrogate::new(1)];
    *schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let moved = PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        rows: vec![(
            Value::Integer(1),
            vec![Value::Integer(5), Value::Integer(10)],
        )],
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
        new_surrogates: vec![Some(Surrogate::new(9))],
    });

    let records = append_via_autocommit(&[insert, moved]);
    let mut h = make_core();
    h.core
        .replay_timeseries_wal(&records, 1, &TombstoneSet::new());

    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    let rows: Vec<(Option<Surrogate>, Vec<Value>)> = h
        .core
        .columnar_engines
        .get(&key)
        .expect("engine after replay")
        .scan_memtable_rows_with_surrogates()
        .collect::<Result<_, _>>()
        .expect("read");
    assert_eq!(
        rows,
        vec![(
            Some(Surrogate::new(9)),
            vec![Value::Integer(5), Value::Integer(10)]
        )]
    );
}
