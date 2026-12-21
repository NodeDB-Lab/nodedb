use std::sync::Arc;

use nodedb_columnar::writer::PROFILE_PLAIN;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{DatabaseId, TenantId, Value};

use super::*;

/// A writer whose columnar budget is `per_engine` bytes.
fn writer(per_engine: usize) -> SegmentWriter {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: per_engine * EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(per_engine),
        })
        .expect("test governor"),
    );
    SegmentWriter::new(
        PROFILE_PLAIN,
        ScopedMemory::new(
            governor,
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Columnar,
        ),
    )
}

/// An engine whose memtable holds rows `(1, "a")`, `(2, "b")`, `(3, "a")`.
fn engine_with_rows() -> MutationEngine {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("tag", ColumnType::String),
    ])
    .expect("schema");
    let mut engine = MutationEngine::new("flush_test".to_string(), schema);
    for (id, tag) in [(1, "a"), (2, "b"), (3, "a")] {
        engine
            .insert(&[Value::Integer(id), Value::String(tag.to_string())], id)
            .expect("insert");
    }
    engine
}

fn memtable_rows(engine: &MutationEngine) -> Vec<Vec<Value>> {
    engine
        .scan_memtable_rows()
        .map(|row| row.expect("read memtable row"))
        .collect()
}

#[test]
fn an_encode_error_keeps_every_memtable_row() {
    let mut engine = engine_with_rows();
    let before = memtable_rows(&engine);
    let segment_id = engine.next_segment_id();

    let mut retained = false;
    let err = flush_memtable_to_segment(&mut engine, &writer(1), None, |_, _| {
        retained = true;
    })
    .expect_err("a one-byte columnar budget refuses the segment encode");

    assert!(
        matches!(err, ColumnarError::BudgetExhausted(_)),
        "unexpected error: {err:?}"
    );
    assert!(!retained, "a failed encode retains no segment");
    assert_eq!(engine.memtable().row_count(), 3);
    assert_eq!(memtable_rows(&engine), before);
    assert_eq!(
        engine.next_segment_id(),
        segment_id,
        "a failed flush allocates no segment id"
    );
}

#[test]
fn a_flush_retains_the_segment_then_drains() {
    let mut engine = engine_with_rows();
    let segment_id = engine.next_segment_id();

    let mut retained: Option<(Vec<u8>, usize)> = None;
    let flushed = flush_memtable_to_segment(
        &mut engine,
        &writer(usize::MAX / EngineId::COUNT),
        None,
        |bytes, surrogates| retained = Some((bytes, surrogates.len())),
    )
    .expect("flush");

    assert_eq!(
        flushed,
        FlushedMemtable {
            segment_id,
            row_count: 3,
        }
    );
    let (bytes, surrogate_count) = retained.expect("the segment is retained");
    assert!(!bytes.is_empty());
    assert_eq!(surrogate_count, 3);
    assert_eq!(engine.memtable().row_count(), 0);
}
