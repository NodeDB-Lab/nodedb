use std::collections::HashMap;
use std::sync::Arc;

use nodedb_physical::physical_plan::{DeclaredColumn, KvCounterShape, KvOp, KvTtlMode};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, Value};

use super::KvAtomicCtx;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::event::WriteOp;
use crate::event::bus::{EventConsumerRx, create_event_bus_with_capacity};
use crate::types::{DatabaseId, TenantId, VShardId};

const TID: u64 = 1;
const COLLECTION: &str = "kv_counters";

struct CoreHarness {
    core: CoreLoop,
    events: EventConsumerRx,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

/// A core whose write events land on `events`.
fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let mut core = CoreLoop::open(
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
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    core.set_event_producer(producers.pop().expect("producer"));
    CoreHarness {
        core,
        events: consumers.pop().expect("consumer"),
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

fn did() -> u64 {
    DatabaseId::DEFAULT.as_u64()
}

fn task() -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TID),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"seed".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        None,
    )
}

fn seed(core: &mut CoreLoop, key: &[u8], value: &[u8]) {
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did(),
            tenant_id: TID,
            collection: COLLECTION,
            key,
            value,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: Surrogate::new(1),
        })
        .expect("a bound row writes");
}

fn stored(core: &CoreLoop, key: &[u8]) -> Vec<u8> {
    core.kv_engine
        .get(did(), TID, COLLECTION, key, crate::engine::kv::current_ms())
        .expect("the key holds a value")
}

fn typed_row(fields: &[(&str, Value)]) -> Vec<u8> {
    let map: HashMap<String, Value> = fields
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode row")
}

/// The `{key, value}` row a KV write event carries for `stored`.
fn kv_row(key: &str, stored: &[u8]) -> Vec<u8> {
    nodedb_query::msgpack_scan::kv_row_msgpack(key, stored).expect("row")
}

fn columns(bytes: &[u8]) -> HashMap<String, Value> {
    match nodedb_types::value_from_msgpack(bytes).expect("decode row") {
        Value::Object(map) => map,
        other => panic!("expected a typed row, got {other:?}"),
    }
}

fn ctx<'a>(task: &'a ExecutionTask, key: &'a [u8], check: &'a RlsWriteCheck) -> KvAtomicCtx<'a> {
    ctx_declared(task, key, check, &[])
}

/// [`ctx`] for a plan that carries `declared`.
fn ctx_declared<'a>(
    task: &'a ExecutionTask,
    key: &'a [u8],
    check: &'a RlsWriteCheck,
    declared: &'a [DeclaredColumn],
) -> KvAtomicCtx<'a> {
    KvAtomicCtx {
        task,
        did: did(),
        tid: TID,
        collection: COLLECTION,
        key,
        surrogate: Surrogate::new(1),
        rls_write_check: check,
        declared,
    }
}

#[test]
fn incr_on_a_typed_row_emits_the_whole_stored_row() {
    let mut h = make_core();
    seed(
        &mut h.core,
        b"player",
        &typed_row(&[
            ("label", Value::String("gold".into())),
            ("n", Value::Integer(5)),
        ]),
    );

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h.core.execute_kv_incr(
        ctx(&t, b"player", &check),
        3,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let event = h.events.try_recv().expect("INCR emits a write event");
    assert_eq!(event.op, WriteOp::Update);
    let new_value = event.new_value.expect("the event carries the new row");
    assert_eq!(
        new_value.as_ref(),
        kv_row("player", &stored(&h.core, b"player")).as_slice(),
        "the event carries the stored row, shaped as the KV read row"
    );
    let row = columns(&new_value);
    assert_eq!(row.get("key"), Some(&Value::String("player".into())));
    assert_eq!(row.get("n"), Some(&Value::Integer(8)));
    assert_eq!(row.get("label"), Some(&Value::String("gold".into())));
}

#[test]
fn incr_float_on_a_typed_row_emits_the_whole_stored_row() {
    let mut h = make_core();
    seed(
        &mut h.core,
        b"player",
        &typed_row(&[
            ("label", Value::String("gold".into())),
            ("score", Value::Float(1.5)),
        ]),
    );

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h
        .core
        .execute_kv_incr_float(ctx(&t, b"player", &check), "1", &KvCounterShape::Raw);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let event = h.events.try_recv().expect("INCR_FLOAT emits a write event");
    let new_value = event.new_value.expect("the event carries the new row");
    assert_eq!(
        new_value.as_ref(),
        kv_row("player", &stored(&h.core, b"player")).as_slice()
    );
    let row = columns(&new_value);
    assert_eq!(row.get("score"), Some(&Value::Float(2.5)));
    assert_eq!(row.get("label"), Some(&Value::String("gold".into())));
}

#[test]
fn incr_on_a_raw_body_emits_the_stored_decimal_text() {
    let mut h = make_core();
    seed(&mut h.core, b"hits", b"41");

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h.core.execute_kv_incr(
        ctx(&t, b"hits", &check),
        1,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let event = h.events.try_recv().expect("INCR emits a write event");
    assert_eq!(
        event.new_value.as_deref(),
        Some(kv_row("hits", b"42").as_slice())
    );
    let row = columns(event.new_value.as_deref().expect("the new row"));
    assert_eq!(row.get("value"), Some(&Value::String("42".into())));
    assert_eq!(stored(&h.core, b"hits"), b"42".to_vec());
}

/// The declared numeric columns a plan carries for `declared`.
fn declare(declared: &[(&str, &str)]) -> Vec<DeclaredColumn> {
    declared
        .iter()
        .map(|(name, declared)| {
            DeclaredColumn::from_declared(name, declared).expect("numeric declaration")
        })
        .collect()
}

fn is_out_of_range(resp: &crate::bridge::envelope::Response) -> bool {
    matches!(
        resp.error_code.as_deref(),
        Some(crate::bridge::envelope::ErrorCode::NumericValueOutOfRange { .. })
    )
}

#[test]
fn incr_past_a_declared_smallint_is_refused_and_writes_nothing() {
    let mut h = make_core();
    let row = typed_row(&[
        ("label", Value::String("gold".into())),
        ("n", Value::Integer(32767)),
    ]);
    seed(&mut h.core, b"player", &row);
    let cols = declare(&[("n", "SMALLINT")]);

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h.core.execute_kv_incr(
        ctx_declared(&t, b"player", &check, &cols),
        1,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
    assert!(
        h.events.try_recv().is_none(),
        "a refused INCR emits no event"
    );
    assert_eq!(stored(&h.core, b"player"), row);

    let resp = h.core.execute_kv_incr(
        ctx_declared(&t, b"player", &check, &cols),
        -1,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(
        columns(&stored(&h.core, b"player")).get("n"),
        Some(&Value::Integer(32766))
    );
}

#[test]
fn incr_float_meets_a_declared_decimal() {
    let mut h = make_core();
    let cols = declare(&[("value", "DECIMAL(5,2)")]);
    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();

    seed(&mut h.core, b"price", b"999.99");
    let resp = h.core.execute_kv_incr_float(
        ctx_declared(&t, b"price", &check, &cols),
        "1",
        &KvCounterShape::Raw,
    );
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, b"price"), b"999.99".to_vec());

    seed(&mut h.core, b"fee", b"1.50");
    let resp = h.core.execute_kv_incr_float(
        ctx_declared(&t, b"fee", &check, &cols),
        "0.005",
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(
        stored(&h.core, b"fee"),
        b"1.51".to_vec(),
        "the stored value is rounded to the declared scale"
    );
    let reply: serde_json::Value =
        nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("decode reply");
    assert_eq!(reply["value"], serde_json::json!(1.51));
    assert_eq!(reply["text"], serde_json::json!("1.51"));
}

#[test]
fn cas_and_getset_past_a_declared_smallint_are_refused() {
    let mut h = make_core();
    let cols = declare(&[("value", "SMALLINT")]);
    seed(&mut h.core, b"slot", b"5");
    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();

    let resp = h
        .core
        .execute_kv_cas(ctx_declared(&t, b"slot", &check, &cols), b"5", b"40000");
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, b"slot"), b"5".to_vec());

    let resp = h
        .core
        .execute_kv_getset(ctx_declared(&t, b"slot", &check, &cols), b"40000", &[]);
    assert!(is_out_of_range(&resp), "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, b"slot"), b"5".to_vec());
    assert!(
        h.events.try_recv().is_none(),
        "a refused write emits no event"
    );

    let resp = h
        .core
        .execute_kv_getset(ctx_declared(&t, b"slot", &check, &cols), b"7", &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, b"slot"), b"7".to_vec());
}

#[test]
fn incr_on_raw_text_that_is_not_an_integer_answers_the_counter_fault() {
    let mut h = make_core();
    seed(&mut h.core, b"name", b"abc");

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h.core.execute_kv_incr(
        ctx(&t, b"name", &check),
        1,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Error);
    assert_eq!(
        resp.error_code.map(|code| *code),
        Some(crate::bridge::envelope::ErrorCode::CounterFault {
            collection: COLLECTION.into(),
            fault: crate::bridge::envelope::CounterFault::NotAnInteger,
        })
    );
    assert!(
        h.events.try_recv().is_none(),
        "a refused INCR emits no event"
    );
    assert_eq!(stored(&h.core, b"name"), b"abc".to_vec());
}

#[test]
fn a_put_emits_the_key_value_row_as_its_new_image() {
    let mut h = make_core();
    let t = task();
    let resp = h.core.execute_kv_put(
        &t,
        crate::data::executor::handlers::kv::crud::KvWriteParams {
            did: did(),
            tid: TID,
            collection: COLLECTION,
            key: b"k",
            value: b"x",
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let event = h.events.try_recv().expect("a put emits a write event");
    assert_eq!(event.op, WriteOp::Insert);
    let row = columns(event.new_value.as_deref().expect("the new row"));
    assert_eq!(row.get("key"), Some(&Value::String("k".into())));
    assert_eq!(row.get("value"), Some(&Value::String("x".into())));
    assert!(event.old_value.is_none(), "a fresh key has no old row");
}

#[test]
fn a_delete_emits_the_removed_row_as_its_old_image() {
    let mut h = make_core();
    seed(&mut h.core, b"k", b"x");
    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let keys = vec![b"k".to_vec(), b"absent".to_vec()];
    let resp = h.core.execute_kv_delete(
        &t,
        crate::data::executor::handlers::kv::crud::KvDeleteParams {
            did: did(),
            tid: TID,
            collection: COLLECTION,
            keys: &keys,
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let event = h.events.try_recv().expect("a delete emits a write event");
    assert_eq!(event.op, WriteOp::Delete);
    assert!(event.new_value.is_none());
    let row = columns(event.old_value.as_deref().expect("the removed row"));
    assert_eq!(row.get("key"), Some(&Value::String("k".into())));
    assert_eq!(row.get("value"), Some(&Value::String("x".into())));
    assert!(
        h.events.try_recv().is_none(),
        "an absent key removes no row and emits no event"
    );
}

#[test]
fn atomic_ops_skip_declared_strict_pk_column() {
    use nodedb_physical::physical_plan::StorageMode;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    use crate::engine::document::store::CollectionConfig;

    let register_strict =
        |core: &mut CoreLoop, pk_col: (&str, ColumnType), val_col: (&str, ColumnType)| {
            let schema = StrictSchema::new(vec![
                ColumnDef::required(pk_col.0, pk_col.1).with_primary_key(),
                ColumnDef::required(val_col.0, val_col.1),
            ])
            .expect("schema");
            core.doc_configs.insert(
                (DatabaseId::DEFAULT, TenantId::new(TID), COLLECTION.into()),
                CollectionConfig::new(COLLECTION).with_storage_mode(StorageMode::Strict { schema }),
            );
        };

    let mut h = make_core();
    register_strict(
        &mut h.core,
        ("acct_id", ColumnType::Int64),
        ("balance", ColumnType::Int64),
    );
    seed(
        &mut h.core,
        b"a1",
        &typed_row(&[
            ("acct_id", Value::Integer(1)),
            ("balance", Value::Integer(10)),
        ]),
    );

    let t = task();
    let check = RlsWriteCheck::already_decided_elsewhere();
    let resp = h.core.execute_kv_incr(
        ctx(&t, b"a1", &check),
        5,
        0,
        KvTtlMode::Preserve,
        &KvCounterShape::Raw,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let row = columns(&stored(&h.core, b"a1"));
    assert_eq!(row.get("acct_id"), Some(&Value::Integer(1)));
    assert_eq!(row.get("balance"), Some(&Value::Integer(15)));

    let resp = h
        .core
        .execute_kv_incr_float(ctx(&t, b"a1", &check), "2.5", &KvCounterShape::Raw);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let row = columns(&stored(&h.core, b"a1"));
    assert_eq!(row.get("acct_id"), Some(&Value::Integer(1)));
    assert_eq!(row.get("balance"), Some(&Value::Float(17.5)));

    let mut h2 = make_core();
    register_strict(
        &mut h2.core,
        ("acct_code", ColumnType::String),
        ("state", ColumnType::String),
    );
    seed(
        &mut h2.core,
        b"s1",
        &typed_row(&[
            ("acct_code", Value::String("pk-1".into())),
            ("state", Value::String("idle".into())),
        ]),
    );

    let resp = h2
        .core
        .execute_kv_cas(ctx(&t, b"s1", &check), b"idle", b"running");
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let row = columns(&stored(&h2.core, b"s1"));
    assert_eq!(row.get("acct_code"), Some(&Value::String("pk-1".into())));
    assert_eq!(row.get("state"), Some(&Value::String("running".into())));

    let resp = h2
        .core
        .execute_kv_getset(ctx(&t, b"s1", &check), b"done", &[]);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let row = columns(&stored(&h2.core, b"s1"));
    assert_eq!(row.get("acct_code"), Some(&Value::String("pk-1".into())));
    assert_eq!(row.get("state"), Some(&Value::String("done".into())));
}
