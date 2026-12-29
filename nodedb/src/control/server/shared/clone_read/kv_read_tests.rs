use super::*;
use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp};

fn scan(sync_envelopes: bool) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::new(1025), "kv"),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
        sync_envelopes,
        include_cursor: false,
    })
}

fn gather(child: PhysicalPlan) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(child),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }))
}

/// A KV source never takes the document surrogate filter, gathered or
/// not. Its envelope rows name themselves by `id`.
#[test]
fn a_kv_source_is_never_read_by_surrogate() {
    assert_eq!(
        source_rows(&gather(scan(true))).expect("rows"),
        SourceRows::KvEnvelope
    );
    assert_eq!(
        source_rows(&scan(true)).expect("rows"),
        SourceRows::KvEnvelope
    );
}

/// A plain KV scan as a source is refused: its `key` cell can be a body
/// field.
#[test]
fn a_plain_kv_scan_source_is_refused() {
    assert!(source_rows(&gather(scan(false))).is_err());
}
