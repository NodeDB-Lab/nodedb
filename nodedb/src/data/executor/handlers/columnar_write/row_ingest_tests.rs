// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};
use nodedb_types::{RlsWriteCheck, Value};

use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, VShardId};

const TID: u64 = 1;
const COLLECTION: &str = "unique_rows";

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

fn row(id: &str) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("v".to_string(), Value::Integer(1)),
    ]))
}

fn schema_bytes() -> Vec<u8> {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    zerompk::to_msgpack_vec(&schema).expect("encode schema")
}

fn insert(
    core: &mut CoreLoop,
    intent: ColumnarInsertIntent,
    rows: Vec<Value>,
) -> crate::bridge::envelope::Response {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
    let schema = schema_bytes();
    core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent,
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
    )
}

fn live_rows(core: &CoreLoop) -> usize {
    core.columnar_engines
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            COLLECTION.to_string(),
        ))
        .map_or(0, |e| e.live_row_count())
}

/// The funnel cancels the batch's record on a unique refusal, so the
/// refusal must leave no row of the batch behind.
#[test]
fn a_duplicate_key_late_in_a_unique_batch_writes_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let seeded = insert(&mut core, ColumnarInsertIntent::Insert, vec![row("a")]);
    assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);

    let refused = insert(
        &mut core,
        ColumnarInsertIntent::InsertUnique,
        vec![row("b"), row("a")],
    );

    assert!(matches!(
        refused.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { .. })
    ));
    assert_eq!(
        live_rows(&core),
        1,
        "the row before the duplicate is not written"
    );
}

/// An upsert whose prior row lives in a flushed segment that does not
/// read is refused. Reading the corrupt row as absent would insert a
/// second row under the same key.
#[test]
fn an_upsert_over_a_corrupt_prior_row_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let seeded = insert(&mut core, ColumnarInsertIntent::Insert, vec![row("a")]);
    assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);

    // Flush row "a" out of the memtable, then hold segment bytes that do
    // not open in its place.
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    );
    let engine = core.columnar_engines.get_mut(&key).expect("engine");
    let segment_id = engine.next_segment_id();
    let _drained = engine.memtable_mut().drain_optimized();
    let sidecar = engine.memtable_surrogates().to_vec();
    engine.on_memtable_flushed(segment_id).expect("flush");
    core.columnar_flushed_segments
        .insert(key.clone(), vec![Vec::new()]);
    core.columnar_flushed_surrogates.insert(key, vec![sidecar]);
    let before = live_rows(&core);

    let payload =
        nodedb_types::value_to_msgpack(&Value::Array(vec![row("a")])).expect("encode rows");
    let schema = schema_bytes();
    let updates = vec![(
        "v".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("encode"),
        ),
    )];
    let refused = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Put,
            on_conflict_updates: &updates,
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

    assert_ne!(refused.status, Status::Ok, "the upsert is refused");
    assert_eq!(live_rows(&core), before);
    let bound = core
        .columnar_engines
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            COLLECTION.to_string(),
        ))
        .expect("engine")
        .pk_index()
        .get(&nodedb_columnar::pk_index::encode_pk(&Value::String(
            "a".into(),
        )))
        .copied()
        .expect("key stays bound");
    assert_eq!(
        bound.segment_id, segment_id,
        "the key still names the flushed row: no replacement row was written"
    );
}

#[test]
fn a_key_repeated_inside_a_unique_batch_writes_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let refused = insert(
        &mut core,
        ColumnarInsertIntent::InsertUnique,
        vec![row("c"), row("c")],
    );

    assert!(matches!(
        refused.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { .. })
    ));
    assert_eq!(live_rows(&core), 0);
}

const DECIMAL_COLLECTION: &str = "decimal_rows";

/// Insert `amount` text into `decimal_rows`, declared
/// `id TEXT PRIMARY KEY, amount DECIMAL`.
fn insert_amount(core: &mut CoreLoop, id: &str, amount: &str) -> crate::bridge::envelope::Response {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Decimal(None)),
    ])
    .expect("valid schema");
    let schema = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let row = Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String(id.into())),
        ("amount".to_string(), Value::String(amount.into())),
    ]));
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode rows");
    core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: DECIMAL_COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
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
    )
}

fn decimal_engine(core: &CoreLoop) -> Option<&nodedb_columnar::MutationEngine> {
    core.columnar_engines.get(&(
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        DECIMAL_COLLECTION.to_string(),
    ))
}

/// Text `"1.50"` into a DECIMAL column stores the Decimal 1.50 exactly,
/// scale included. Text that is no decimal is refused before the batch
/// mutates anything.
#[test]
fn decimal_text_coerces_exactly_and_invalid_text_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());

    let stored = insert_amount(&mut core, "a", "1.50");
    assert_eq!(stored.status, Status::Ok, "{:?}", stored.error_code);
    let engine = decimal_engine(&core).expect("collection created");
    let row = engine
        .memtable()
        .get_row(0)
        .expect("row reads")
        .expect("row present");
    let amount = row
        .iter()
        .find_map(|cell| match cell {
            Value::Decimal(d) => Some(*d),
            _ => None,
        })
        .expect("amount stored as a Decimal");
    assert_eq!(amount.to_string(), "1.50");
    assert_eq!(amount.scale(), 2);
    assert_eq!(engine.live_row_count(), 1);

    let refused = insert_amount(&mut core, "b", "one fifty");
    assert_eq!(
        refused.status,
        Status::Error,
        "invalid DECIMAL text is refused"
    );
    assert_eq!(
        decimal_engine(&core)
            .expect("collection kept")
            .live_row_count(),
        1,
        "the refused batch mutates nothing"
    );
}

/// A composite key decides uniqueness on every key column: rows that
/// share one key column are distinct, and only the full key repeats.
#[test]
fn a_unique_insert_keys_on_every_column_of_a_composite_key() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("region", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .expect("valid schema");
    let schema = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let composite = |region: &str, id: i64| {
        Value::Object(std::collections::HashMap::from([
            ("region".to_string(), Value::String(region.into())),
            ("id".to_string(), Value::Integer(id)),
        ]))
    };
    let mut unique = |rows: Vec<Value>| {
        let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("encode rows");
        core.execute_columnar_insert(
            &task(),
            ColumnarInsertParams {
                collection: COLLECTION,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::InsertUnique,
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
        )
    };

    let shared_region = unique(vec![composite("eu", 1), composite("eu", 2)]);
    assert_eq!(
        shared_region.status,
        Status::Ok,
        "{:?}",
        shared_region.error_code
    );
    let repeated = unique(vec![composite("eu", 1)]);
    assert!(matches!(
        repeated.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { .. })
    ));
    assert_eq!(live_rows(&core), 2);
}

#[test]
fn write_policy_blocks_owner_takeover_on_insert_and_on_conflict_but_allows_own_row() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::sync::wire::SyncProvenance;

    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::data::executor::handlers::columnar_write::row_ingest::RowIngestParams;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let coll = "col_takeover";
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("owner", ColumnType::String),
        ColumnDef::required("note", ColumnType::String),
    ])
    .expect("valid schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    let make_row = |id: &str, owner: &str, note: &str| {
        Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("owner".to_string(), Value::String(owner.into())),
            ("note".to_string(), Value::String(note.into())),
        ]))
    };
    let bob_check = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode predicate"),
    );

    let seed_payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
        make_row("r_alice", "alice", "orig"),
        make_row("r_bob", "bob", "orig"),
    ]))
    .expect("encode seed");
    let seed = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: coll,
            payload: &seed_payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(seed.status, Status::Ok, "{:?}", seed.error_code);

    let hijack =
        nodedb_types::value_to_msgpack(&Value::Array(vec![make_row("r_alice", "bob", "hijacked")]))
            .expect("encode hijack");

    // Plain Insert / Put overwrite and ON CONFLICT DO UPDATE must all refuse
    // replacing Alice's row even though the incoming/merged body says bob.
    let updates = vec![
        (
            "owner".to_string(),
            nodedb_physical::physical_plan::UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::String("bob".into())).expect("owner"),
            ),
        ),
        (
            "note".to_string(),
            nodedb_physical::physical_plan::UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::String("hijacked".into())).expect("note"),
            ),
        ),
    ];
    for (intent, upd) in [
        (ColumnarInsertIntent::Insert, &[][..]),
        (ColumnarInsertIntent::Put, &[][..]),
        (ColumnarInsertIntent::Put, updates.as_slice()),
    ] {
        let refused = core.execute_columnar_insert(
            &task(),
            ColumnarInsertParams {
                collection: coll,
                payload: &hijack,
                format: "msgpack",
                intent,
                on_conflict_updates: upd,
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &bob_check,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert!(
            matches!(
                refused.error_code.as_deref(),
                Some(ErrorCode::RejectedAuthz { .. })
            ),
            "overwrite with {intent:?} must be refused: {:?}",
            refused.error_code
        );
    }

    // Sync Insert overwriting Alice's row must reject with RlsPolicyViolation and consume seq.
    let prov = SyncProvenance {
        producer_id: 9,
        epoch: 1,
        stream_id: 1,
        seq: 1,
    };
    let sync_refused = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: coll,
            payload: &hijack,
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: Some(&prov),
            system_from: None,
            restored_versions: &[],
            rls_write_check: &bob_check,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert!(
        matches!(
            sync_refused.error_code.as_deref(),
            Some(ErrorCode::SyncRejected {
                applied_seq: 1,
                violation: nodedb_types::sync::violation::ViolationType::RlsPolicyViolation { .. },
                ..
            })
        ),
        "sync insert takeover must fail with SyncRejected(RlsPolicyViolation): {:?}",
        sync_refused.error_code
    );

    // Alice's row stays untouched.
    let key = (DatabaseId::DEFAULT, TenantId::new(TID), coll.to_string());
    let pk_alice = nodedb_columnar::pk_index::encode_pk(&Value::String("r_alice".into()));
    let stored_alice = core
        .read_columnar_row_by_pk(&key, &pk_alice)
        .expect("read alice")
        .expect("alice row present");
    assert_eq!(stored_alice[1], Value::String("alice".into()));
    assert_eq!(stored_alice[2], Value::String("orig".into()));

    // Updating bob's own row via Put and ON CONFLICT, or inserting a fresh row, succeeds.
    let own_update = nodedb_types::value_to_msgpack(&Value::Array(vec![
        make_row("r_bob", "bob", "mine-updated"),
        make_row("r_new", "bob", "fresh"),
    ]))
    .expect("encode own");
    let ok = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: coll,
            payload: &own_update,
            format: "msgpack",
            intent: ColumnarInsertIntent::Put,
            on_conflict_updates: &updates,
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &[],
            rls_write_check: &bob_check,
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    );
    assert_eq!(ok.status, Status::Ok, "{:?}", ok.error_code);
    let pk_bob = nodedb_columnar::pk_index::encode_pk(&Value::String("r_bob".into()));
    let stored_bob = core
        .read_columnar_row_by_pk(&key, &pk_bob)
        .expect("read bob")
        .expect("bob row present");
    assert_eq!(stored_bob[2], Value::String("hijacked".into()));

    // Un-injected PendingInjection fails closed even against an empty/absent key.
    let res = core.insert_columnar_rows(
        &task(),
        RowIngestParams {
            engine_key: &key,
            schema: &schema,
            bitemporal: false,
            system_from: None,
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            ndb_rows: &[make_row("r_brand_new", "bob", "n")],
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::pending_injection(),
            provenance: None,
            collect_stored_rows: false,
            collect_events: false,
        },
    );
    assert!(res.is_err());
}
