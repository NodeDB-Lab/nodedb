use super::*;

/// An ingest a later truncate of its collection drops is left out, and
/// every other ingest is kept.
#[test]
fn only_ingests_before_their_collections_last_truncate_drop() {
    let truncate = |name: &str| {
        nodedb_physical::physical_plan::PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: nodedb_types::QualifiedCollection::new(
                crate::types::DatabaseId::DEFAULT,
                name,
            ),
            restart_identity: false,
        })
    };
    let plans = vec![truncate("a"), truncate("b"), truncate("a")];
    let mut state = TimeseriesResolveState::for_plans(&plans);
    let a = nodedb_types::QualifiedCollection::new(crate::types::DatabaseId::DEFAULT, "a");
    state.plan_index = 1;
    assert!(state.truncated_later(a.as_str()), "a truncates again at 2");
    state.plan_index = 2;
    assert!(!state.truncated_later(a.as_str()));
    assert!(!state.truncated_later("absent"));
}
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::timeseries::columnar_memtable::{ColumnType, ColumnValue, TimeKind};
use crate::engine::timeseries::resolved_ingest::ResolvedTsRow;
use crate::types::DatabaseId;

/// A sequenced transaction's resolved ingest is logged with the rows it
/// carries, never resolved again, and installs by column name.
#[test]
fn a_resolved_ingest_serializes_the_rows_it_carries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = make_core_with_dir(dir.path());
    let batch = ResolvedTsBatch {
        measurement: "metrics".to_string(),
        columns: vec![
            (
                "timestamp".to_string(),
                ColumnType::Timestamp(TimeKind::Millis),
            ),
            ("value".to_string(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        drift: TsDriftPolicy::Refuse,
        now_ms: 7_000,
        resolved_bytes: 16,
        emits_events: false,
        rows: vec![ResolvedTsRow {
            line: 0,
            timestamp_ms: 5_000,
            values: vec![ColumnValue::Timestamp(5_000), ColumnValue::Float64(1.5)],
            absent: Vec::new(),
            image: Vec::new(),
        }],
        rejected: 0,
        first_rejection: None,
        carried_system: false,
    };
    let op = TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: batch.to_bytes().expect("encode batch"),
        format: RESOLVED_INGEST_FORMAT.to_string(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    };
    let mut state = TimeseriesResolveState::default();
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    core.serialize_timeseries_op(
        &make_default_task(),
        1,
        TxnId::new(1),
        &op,
        &mut state,
        &mut ops,
    )
    .expect("serialize the resolved ingest");

    assert_eq!(ops.len(), 1);
    let record = crate::wal::decode_batch_record(&ops[0].payload).expect("decode record");
    assert_eq!(record.format.as_deref(), Some(RESOLVED_INGEST_FORMAT));
    let logged = ResolvedTsBatch::from_bytes(&record.payload).expect("decode batch");
    assert_eq!(logged, batch.with_drift(TsDriftPolicy::ApplyByName));
    assert!(state.resolved_schemas.contains_key("metrics"));
}
